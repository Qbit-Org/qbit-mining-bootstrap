use super::*;
use crate::metrics::{time_pool_acquire, LockKind, Metrics, OrderLockHolder, Outcome};
use sqlx::pool::PoolConnection;
use sqlx::PgConnection;

mod acquire;
mod liveness;
#[cfg(test)]
mod liveness_tests;

const SESSION_ALLOCATION_ATTEMPTS: usize = 1024;
/// How long a ledger checkout may wait for a connection.
const ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

#[derive(Debug, thiserror::Error)]
#[error("no free session extranonce found after 1024 allocation attempts; retry subscription")]
pub struct SessionAllocationExhausted;

#[derive(Debug, Default)]
struct SessionOwnerState {
    stopped: bool,
    active: usize,
}

#[derive(Debug)]
pub(super) struct SessionOwner {
    pub(super) token: String,
    state: std::sync::Mutex<SessionOwnerState>,
}

#[derive(Debug)]
struct ActiveSession(std::sync::Arc<SessionOwner>);

impl SessionOwner {
    #[cfg(test)]
    fn new_for_tests() -> Self {
        Self {
            token: Uuid::new_v4().to_string(),
            state: std::sync::Mutex::default(),
        }
    }
    fn start(self: &std::sync::Arc<Self>) -> Result<ActiveSession> {
        let mut state = self.state.lock().unwrap();
        ensure!(!state.stopped, "session allocator is stopped");
        state.active += 1;
        Ok(ActiveSession(self.clone()))
    }

    pub(super) fn stop(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        ensure!(
            state.active == 0,
            "cannot report stopped with active or pending sessions"
        );
        state.stopped = true;
        Ok(())
    }
}

impl Drop for ActiveSession {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().active -= 1;
    }
}

/// Owns a four-byte extranonce for the lifetime of a subscribed connection.
/// This is deliberately not Clone: dropping the owner releases its reservation.
#[derive(Debug)]
#[must_use = "retain the reservation guard for the entire subscribed session"]
pub struct SessionId {
    id: u32,
    reservation: Option<(PgPool, String)>,
    metrics: Option<std::sync::Arc<Metrics>>,
    _active: Option<ActiveSession>,
}

impl SessionId {
    pub fn value(&self) -> u32 {
        self.id
    }

    /// Release after a caller has finished using this session, awaiting the
    /// durable cleanup. Drop provides the cancellation/disconnect fallback.
    pub async fn release(mut self) -> Result<()> {
        if let Some((pool, token)) = &self.reservation {
            sqlx::query("DELETE FROM qbit_prism_session_reservations WHERE extranonce1=$1 AND reservation_token=$2")
                .bind(i64::from(self.id)).bind(token)
                .execute(&mut *time_pool_acquire(self.metrics.as_deref(), pool.acquire()).await?).await?;
            self.reservation = None;
        }
        Ok(())
    }
}

/// Backends without a PostgreSQL ledger can supply their own unique ID.
impl From<u32> for SessionId {
    fn from(id: u32) -> Self {
        Self {
            id,
            reservation: None,
            metrics: None,
            _active: None,
        }
    }
}

impl std::fmt::LowerHex for SessionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::LowerHex::fmt(&self.id, f)
    }
}

impl Drop for SessionId {
    fn drop(&mut self) {
        let Some((pool, token)) = self.reservation.take() else {
            return;
        };
        let id = self.id;
        let metrics = self.metrics.take();
        // Shutdown/cancellation must not release somebody else's replacement.
        // A lost commit response or failed cleanup can retain a reservation;
        // this is safe, and stopped-owner reclamation handles normal shutdown.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let cleanup = async {
                    sqlx::query("DELETE FROM qbit_prism_session_reservations WHERE extranonce1=$1 AND reservation_token=$2")
                        .bind(i64::from(id)).bind(token)
                        .execute(&mut *time_pool_acquire(metrics.as_deref(), pool.acquire()).await?).await
                }.await;
                if let Err(error) = cleanup {
                    tracing::warn!(%error, "session reservation cleanup deferred");
                }
            });
        }
    }
}

/// What a connection tells the cluster about itself once its startup gates
/// have passed. Every variant reads the schema version, the declared
/// capabilities and the migration source first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Registration {
    /// A `run` frontend: refuse a halted cluster, then write the `starting`
    /// heartbeat that `fatal-state clear` later expects to become `stopped`.
    Frontend,
    /// A one-shot command that writes ordinary ledger rows: refuse a halted
    /// cluster exactly as a frontend would, but write no heartbeat. The
    /// command has no shutdown path that could attest `stopped`, and its
    /// instance ID may be a live frontend's.
    Tool,
    /// Recovery and migration: usable during a halt, never registered.
    Operator,
}

impl Registration {
    fn refuses_halt(self) -> bool {
        matches!(self, Self::Frontend | Self::Tool)
    }

    fn announces_frontend(self) -> bool {
        self == Self::Frontend
    }
}

/// What the operator's `qbit-prism-server migrate` asks of the migration
/// beyond what every connect with `initialize` applies
/// ([`Ledger::connect_migrate`]). Every other connect takes the default,
/// a frontend's with `PRISM_POSTGRES_INIT_SCHEMA=1` included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrateOptions {
    /// What a pending share-hash backfill gets: every connect's
    /// [`ShareHashBackfill::Initialize`], or for `migrate`
    /// [`ShareHashBackfill::Finish`] or, with `--defer-share-hashes`,
    /// [`ShareHashBackfill::Defer`].
    pub share_hashes: ShareHashBackfill,
    /// How 013's, 024's and 031's indexes are built: concurrently, or for
    /// `migrate --offline-indexes` plainly in one transaction, which
    /// refuses a live instance.
    pub index_build: IndexBuildMode,
}

impl Default for MigrateOptions {
    /// Every connect's but the operator's `migrate`.
    fn default() -> Self {
        Self {
            share_hashes: ShareHashBackfill::Initialize,
            index_build: IndexBuildMode::Concurrent,
        }
    }
}

impl From<ShareHashBackfill> for MigrateOptions {
    /// `migrate` with that backfill mode and concurrent index builds, as
    /// before `--offline-indexes`.
    fn from(share_hashes: ShareHashBackfill) -> Self {
        Self {
            share_hashes,
            ..Self::default()
        }
    }
}

impl Ledger {
    #[cfg(test)]
    pub(crate) fn offline_for_tests(pool: PgPool, instance_id: String) -> Self {
        Self {
            pool,
            instance_id,
            session_owner: std::sync::Arc::new(SessionOwner::new_for_tests()),
            metrics: None,
            config_fingerprint: std::sync::Arc::default(),
            dual_writer_identity: std::sync::Arc::default(),
            own_log_lost: std::sync::Arc::default(),
            claim_observer: std::sync::Arc::default(),
            fanout_claim_observer: std::sync::Arc::default(),
            carry: std::sync::Arc::default(),
            compact_decode_hook: Default::default(),
            snapshot_decode_hook: Default::default(),
        }
    }

    /// Begin a ledger transaction, recording this ledger's pool acquisition.
    /// The `BEGIN` round trip itself is [`shielded_begin`]: a caller cancelled
    /// while it is in flight leaves no transaction behind on the connection.
    pub(super) async fn begin(&self) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
        shielded_begin(self.acquire().await?).await
    }

    /// Take one advisory lock, recording this ledger's wait for it.
    pub(super) async fn lock(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        key: i64,
    ) -> Result<(), sqlx::Error> {
        lock(tx, key, self.metrics.as_deref()).await
    }

    /// The metrics of an `ORDER_LOCK` a server-side call takes itself
    /// ([`CalledOrderLock`], #711), armed before the call is sent.
    pub(super) fn called_order_lock(&self, holder: OrderLockHolder) -> CalledOrderLock<'_> {
        CalledOrderLock::arm(self.metrics.as_deref(), holder)
    }

    /// Take `ORDER_LOCK`, recording this ledger's wait for it and, through the
    /// returned guard, how long `holder` then holds it (#602). Keep the guard
    /// until the transaction has committed or rolled back.
    pub(super) async fn lock_order(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        holder: OrderLockHolder,
    ) -> Result<OrderHold<'_>, sqlx::Error> {
        lock_order(tx, self.metrics.as_deref(), holder).await
    }

    /// Connect without native telemetry: nothing is recorded and behaviour is
    /// identical to [`Ledger::connect_with_metrics`] with `None`.
    pub async fn connect(
        url: &str,
        instance_id: String,
        max_connections: u32,
        initialize: bool,
    ) -> Result<Self> {
        Self::connect_with_metrics(url, instance_id, max_connections, initialize, None).await
    }

    /// Connect and, when a registry is supplied, record every advisory-lock
    /// wait and transaction pool acquisition this ledger performs. Passing
    /// `None` records nothing and leaves behaviour and results identical.
    pub async fn connect_with_metrics(
        url: &str,
        instance_id: String,
        max_connections: u32,
        initialize: bool,
        metrics: Option<std::sync::Arc<Metrics>>,
    ) -> Result<Self> {
        Self::connect_inner(
            url,
            instance_id,
            max_connections,
            initialize,
            metrics,
            Registration::Frontend,
            MigrateOptions::default(),
        )
        .await
    }

    /// Connect for a one-shot operator command (`self-check`, `import-audits`,
    /// `backfill-ctv`, `broadcast-ctv`). The startup gates are those of
    /// [`Ledger::connect`]: the schema version, the declared capabilities,
    /// the migration source and the halt guard. What differs is that no
    /// `starting` heartbeat is written, so a normally exited command leaves
    /// no `qbit_prism_instances` row for `fatal-state clear` to refuse, and a
    /// live frontend that shares the configured instance ID keeps its status
    /// and session-owner token. `instance_id` still names this process in
    /// the rows it claims. Ordinary ledger mutations enforce the write guard
    /// as they do for a frontend.
    pub async fn connect_tool(
        url: &str,
        instance_id: String,
        max_connections: u32,
        initialize: bool,
        metrics: Option<std::sync::Arc<Metrics>>,
    ) -> Result<Self> {
        Self::connect_inner(
            url,
            instance_id,
            max_connections,
            initialize,
            metrics,
            Registration::Tool,
            MigrateOptions::default(),
        )
        .await
    }

    /// Recovery and migration must be usable during a halt without
    /// registering a frontend. Ordinary ledger mutations still enforce the
    /// write guard. With `initialize`, a pending share-hash backfill that
    /// permits serving is left to [`Ledger::connect_migrate`], as every
    /// other connect leaves it.
    pub async fn connect_operator(url: &str, initialize: bool) -> Result<Self> {
        Self::connect_as_operator(url, initialize, MigrateOptions::default()).await
    }

    /// `qbit-prism-server migrate`: [`Ledger::connect_operator`] with
    /// `initialize`, applying the migration as `options` asks. The
    /// operator's `migrate` is the one connect whose options may differ
    /// from the default: its share-hash backfill on a populated 2.x.x source
    /// is `options.share_hashes`'s ([`ShareHashBackfill::Finish`] or, with
    /// `--defer-share-hashes`, [`ShareHashBackfill::Defer`]), so it is the
    /// one connect that finishes a backfill that permits serving, and with
    /// `--offline-indexes` it builds 013's, 024's and 031's indexes plainly,
    /// once no instance is live.
    pub async fn connect_migrate(url: &str, options: impl Into<MigrateOptions>) -> Result<Self> {
        Self::connect_as_operator(url, true, options.into()).await
    }

    /// The operator's connect, shared by [`Ledger::connect_operator`] and
    /// [`Ledger::connect_migrate`].
    async fn connect_as_operator(
        url: &str,
        initialize: bool,
        options: MigrateOptions,
    ) -> Result<Self> {
        Self::connect_inner(
            url,
            "fatal-state-operator".into(),
            2,
            initialize,
            None,
            Registration::Operator,
            options,
        )
        .await
    }

    async fn connect_inner(
        url: &str,
        instance_id: String,
        max_connections: u32,
        initialize: bool,
        metrics: Option<std::sync::Arc<Metrics>>,
        registration: Registration,
        options: MigrateOptions,
    ) -> Result<Self> {
        Self::install_tcp_liveness();
        ensure!(!instance_id.is_empty(), "instance ID must not be empty");
        let timeout_setting = |name: &str, default: u64| -> Result<String> {
            let millis = std::env::var(name)
                .ok()
                .map(|value| value.parse::<u64>())
                .transpose()?
                .unwrap_or(default);
            ensure!(
                (1..=600_000).contains(&millis),
                "{name} must be between 1 and 600000 milliseconds"
            );
            Ok(millis.to_string())
        };
        let statement_timeout = timeout_setting("PRISM_DATABASE_STATEMENT_TIMEOUT_MS", 15_000)?;
        let lock_timeout = timeout_setting("PRISM_DATABASE_LOCK_TIMEOUT_MS", 5_000)?;
        let probe_idle = acquire::probe_idle_setting()?;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(2))
            .acquire_timeout(ACQUIRE_TIMEOUT)
            // The liveness probe on checkout is gated on the idle gap instead
            // of running on every acquire; see `acquire::probe_before_acquire`.
            .test_before_acquire(false)
            .before_acquire(move |connection, metadata| {
                acquire::probe_before_acquire(connection, metadata, probe_idle)
            })
            .after_connect(move |connection,_| {
                let statement_timeout = statement_timeout.clone();
                let lock_timeout = lock_timeout.clone();
                Box::pin(async move {
                    sqlx::query("SELECT set_config('statement_timeout',$1,false),set_config('lock_timeout',$2,false),set_config('synchronous_commit',CASE WHEN current_setting('synchronous_commit')='remote_apply' THEN 'remote_apply' ELSE 'on' END,false),set_config($3,$4,false),set_config($5,$6,false),set_config($7,$8,false),set_config($9,$10,false)")
                        .bind(statement_timeout).bind(lock_timeout)
                        // #886: the server drops a session whose client went silent.
                        .bind(liveness::SERVER_SETTINGS[0].0).bind(liveness::SERVER_SETTINGS[0].1)
                        .bind(liveness::SERVER_SETTINGS[1].0).bind(liveness::SERVER_SETTINGS[1].1)
                        .bind(liveness::SERVER_SETTINGS[2].0).bind(liveness::SERVER_SETTINGS[2].1)
                        .bind(liveness::SERVER_SETTINGS[3].0).bind(liveness::SERVER_SETTINGS[3].1)
                        .execute(&mut *connection).await?;
                    let durable:bool=sqlx::query_scalar("SELECT current_setting('fsync')='on' AND current_setting('full_page_writes')='on'").fetch_one(&mut *connection).await?;
                    if !durable {return Err(sqlx::Error::Protocol("PostgreSQL fsync and full_page_writes must be enabled for durable share acknowledgement".into()));}
                    Ok(())
                })
            })
            .connect(url)
            .await?;
        if initialize {
            let online = migration::migrate_schema_committed(
                &pool,
                &instance_id,
                options.share_hashes,
                metrics.as_deref(),
            )
            .await?;
            // 002's share-hash backfill on a populated 2.x.x source, then the
            // index rebuilds and the partition conversion, run after the
            // commit, outside the migration transaction: the backfill in
            // bounded batches, the rebuilds with CONCURRENTLY so appends
            // continue. Each is recorded once it has completed, and the gate
            // below refuses the database until then. Deferred, the backfill
            // maps its recent range there instead, and the gate serves the
            // database with 2 unrecorded once that has permitted serving;
            // the operator's plain `migrate` maps the rest after the others.
            for pending in &online {
                // 013, 024 and 031 build concurrently unless `migrate
                // --offline-indexes` asked for plain builds (`connect_migrate`).
                migration::apply_online_migration(
                    &pool,
                    pending,
                    options.index_build,
                    metrics.as_deref(),
                )
                .await?;
            }
        }
        // The startup gate. Every start, with or without `initialize`, reads
        // the schema version and the declared capabilities before any
        // accounting statement: a newer binary never reaches the claim path
        // on a database it has not migrated, and an older binary is kept off
        // a format it must not touch by the capabilities a release declares,
        // not by the version number, so a rollout can replace one frontend
        // at a time.
        migration::require_schema_version(&pool).await?;
        migration::require_known_capabilities(&pool).await?;
        let ledger = Self {
            pool,
            instance_id,
            session_owner: std::sync::Arc::new(SessionOwner {
                token: Uuid::new_v4().to_string(),
                state: std::sync::Mutex::default(),
            }),
            metrics,
            config_fingerprint: std::sync::Arc::default(),
            dual_writer_identity: std::sync::Arc::default(),
            own_log_lost: std::sync::Arc::default(),
            claim_observer: std::sync::Arc::default(),
            fanout_claim_observer: std::sync::Arc::default(),
            carry: std::sync::Arc::default(),
            #[cfg(test)]
            compact_decode_hook: Default::default(),
            #[cfg(test)]
            snapshot_decode_hook: Default::default(),
        };
        let source = migration::require_migration_source(&ledger.pool).await?;
        tracing::info!(
            state = %source.source_state,
            release = ?source.source_release,
            prior_schema_version = source.prior_schema_version,
            "PRISM database source"
        );
        if registration.refuses_halt() {
            let mut tx = ledger.begin().await?;
            writable(&mut tx).await?;
            tx.commit().await?;
        }
        if registration.announces_frontend() {
            ledger.heartbeat(HeartbeatStatus::Starting).await?;
        }
        Ok(ledger)
    }

    /// Every server in a cluster must agree on consensus, payout and signing
    /// configuration. The fingerprint excludes local ports and instance IDs.
    ///
    /// `signer_keys` are this frontend's public signing keys. Writing a
    /// fingerprint onto a reset (NULL) one is a rotation, and it is refused
    /// in the same transaction while any unfinished outbox row (pending or
    /// offered but not yet landed) stores other keys: no frontend with the
    /// new keys could rebuild such a candidate, and the rotation procedure
    /// drains and stops the old frontends first.
    pub async fn configure(&self, fingerprint: &str, signer_keys: &SignerKeys) -> Result<()> {
        let mut tx = self.begin().await?;
        writable(&mut tx).await?;
        let (saved, revision): (Option<String>, i64) = sqlx::query_as(
            "SELECT config_fingerprint,payout_revision FROM qbit_prism_cluster WHERE singleton FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await?;
        if let Some(saved) = saved {
            ensure!(
                saved == fingerprint,
                "cluster configuration fingerprint mismatch at payout revision {revision}; use the active policy (see qbit_prism_policy_transitions)"
            );
        } else {
            let foreign: Vec<String> = sqlx::query_scalar(&format!(
                "SELECT block_hash FROM qbit_block_candidate_outbox WHERE state IN {} AND (candidate->'signer_keys'->>'manifest_key_hex' IS DISTINCT FROM $1 OR candidate->'signer_keys'->>'ledger_key_hex' IS DISTINCT FROM $2) ORDER BY block_hash",
                CandidateState::UNFINISHED_SQL
            ))
            .bind(&signer_keys.manifest_key_hex)
            .bind(&signer_keys.ledger_key_hex)
            .fetch_all(&mut *tx)
            .await?;
            ensure!(
                foreign.is_empty(),
                "refusing to pin a new cluster fingerprint: unfinished block candidates {} were signed with other keys. \
                 Drain the outbox with the frontends that hold those keys, stop them, and only then reset the fingerprint",
                foreign.join(", ")
            );
            sqlx::query("UPDATE qbit_prism_cluster SET config_fingerprint=$1 WHERE singleton")
                .bind(fingerprint)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        // Retained only once the pin or the match is durable. A later writer
        // fence compares the row it re-reads (`FOR SHARE`, or `FOR KEY SHARE`
        // for job persistence) against this value.
        let _ = self.config_fingerprint.set(fingerprint.to_owned());
        Ok(())
    }

    /// Record this frontend's dual-writer identity, from `PRISM_NODE_INDEX`
    /// and `PRISM_CARRY_OWNER`, before any task uses this ledger. Every clone
    /// sees it. A second call with another identity is refused.
    pub fn set_dual_writer_identity(
        &self,
        identity: crate::node_identity::NodeIdentity,
    ) -> Result<()> {
        let recorded = self.dual_writer_identity.get_or_init(|| identity);
        ensure!(
            *recorded == identity,
            "this ledger already serves dual-writer node {}",
            recorded.node
        );
        Ok(())
    }

    /// The dual-writer identity this frontend runs as; `None` for a single
    /// writer, whose behaviour is 3.0's.
    pub fn dual_writer_identity(&self) -> Option<crate::node_identity::NodeIdentity> {
        self.dual_writer_identity.get().copied()
    }

    /// Record whether this node's own log is lost (D-8): the peer sync sets
    /// it when the database showed rollback evidence while the frontend ran,
    /// a restore under it, and then stops the frontend. Its sequences may sit
    /// below rows of its own the peer holds, so until the process exits no
    /// share is appended, a credited deferred share included. Only a running
    /// peer sync sets it, so a ledger without one, a single writer's
    /// included, never refuses.
    pub fn set_own_log_lost(&self, lost: bool) {
        self.own_log_lost
            .store(lost, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether this node's own log is lost; see [`Ledger::set_own_log_lost`].
    pub fn own_log_lost(&self) -> bool {
        self.own_log_lost.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The cluster fingerprint this frontend pinned or verified in
    /// [`Ledger::configure`], or `None` before `configure` has succeeded.
    ///
    /// Writers fence against a fingerprint reset by re-reading
    /// `qbit_prism_cluster.config_fingerprint` `FOR SHARE` (`FOR KEY SHARE`
    /// for job persistence, which a reset still waits for: see
    /// `lock_cluster_authority`) in their own transaction and refusing when it
    /// is not this value.
    pub fn config_fingerprint(&self) -> Option<&str> {
        self.config_fingerprint.get().map(String::as_str)
    }

    pub async fn release_session_owner_reservations(&self) -> Result<()> {
        sqlx::query("DELETE FROM qbit_prism_session_reservations WHERE owner_token=$1")
            .bind(&self.session_owner.token)
            .execute(&mut *self.acquire().await?)
            .await?;
        Ok(())
    }

    /// Reserve a four-byte extranonce across every frontend, including at wrap.
    /// The caller must retain the returned guard for the entire session.
    pub async fn new_session_id(&self) -> Result<SessionId> {
        // Count even an allocation still waiting for a connection/commit, so
        // shutdown cannot publish stopped ahead of an in-flight allocation.
        let active = self.session_owner.start()?;
        for _ in 0..SESSION_ALLOCATION_ATTEMPTS {
            // Each attempt has its own short transaction. The unique key,
            // rather than an extra global lock, arbitrates wrapped candidates.
            let mut tx = self.begin().await?;
            let id: i64 = sqlx::query_scalar("SELECT nextval('qbit_prism_session_sequence')")
                .fetch_one(&mut *tx)
                .await?;
            let id = u32::try_from(id)?;
            let token = Uuid::new_v4().to_string();
            let reserved = sqlx::query("INSERT INTO qbit_prism_session_reservations AS held (extranonce1,instance_id,owner_token,reservation_token) VALUES($1,$2,$3,$4) ON CONFLICT(extranonce1) DO UPDATE SET instance_id=EXCLUDED.instance_id,owner_token=EXCLUDED.owner_token,reservation_token=EXCLUDED.reservation_token,created_at=clock_timestamp() WHERE EXISTS (SELECT 1 FROM qbit_prism_instances owner WHERE owner.instance_id=held.instance_id AND owner.status->>'state'='stopped' AND owner.status->>'session_owner_token'=held.owner_token)")
                .bind(i64::from(id)).bind(&self.instance_id).bind(&self.session_owner.token).bind(&token)
                .execute(&mut *tx).await?.rows_affected();
            if reserved == 0 {
                tx.rollback().await?;
                continue;
            }
            let referenced: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM qbit_prism_jobs WHERE lower(payload->>'extranonce1')=$1 AND expires_at>clock_timestamp())")
                .bind(format!("{id:08x}")).fetch_one(&mut *tx).await?;
            if referenced {
                tx.rollback().await?;
                continue;
            }
            // Until now cancellation only rolls back an uncommitted attempt.
            // Arm cleanup before commit; a lost commit response can at worst
            // retain this token, never allow an unsafe reuse.
            let session = SessionId {
                id,
                reservation: Some((self.pool.clone(), token)),
                metrics: self.metrics.clone(),
                _active: Some(active),
            };
            tx.commit().await?;
            return Ok(session);
        }
        Err(SessionAllocationExhausted.into())
    }

    pub async fn payout_revision(&self) -> Result<i64> {
        Ok(sqlx::query_scalar(&format!(
            "SELECT payout_revision FROM qbit_prism_cluster WHERE singleton AND {SERVING}"
        ))
        .fetch_one(&mut *self.acquire().await?)
        .await?)
    }
}

/// Times one advisory-lock wait and records exactly one observation for it.
///
/// A wait that ends normally is recorded by [`WaitGuard::complete`], which also
/// disarms the guard. A wait whose future is dropped first — a cancelled share
/// append, a `tokio::time::timeout` that elapses — is recorded as a failure
/// with the time actually spent waiting, so cancellation stays distinct from
/// "no wait happened". The guard itself allocates nothing; the labels are
/// allocated inside the metrics API when it records. The metrics mutex is
/// taken only after the wait has ended, never across an `.await`.
struct WaitGuard<'a> {
    metrics: Option<&'a Metrics>,
    kind: LockKind,
    started: std::time::Instant,
}

impl<'a> WaitGuard<'a> {
    /// Start the clock. Callers construct a guard only when a handle exists,
    /// so an unattached ledger reads no clock and records nothing.
    fn arm(metrics: &'a Metrics, kind: LockKind) -> Self {
        Self {
            metrics: Some(metrics),
            kind,
            started: std::time::Instant::now(),
        }
    }

    /// Record the completed wait and disarm. Taking the handle out first makes
    /// the disarm unconditional, so `Drop` cannot record a second observation.
    fn complete(mut self, result: Outcome) {
        let elapsed = self.started.elapsed();
        if let Some(metrics) = self.metrics.take() {
            metrics.observe_advisory_lock(self.kind, result, elapsed);
        }
    }

    /// Disarm without recording, handing back the registry.
    fn disarm(mut self) -> Option<&'a Metrics> {
        self.metrics.take()
    }
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        if let Some(metrics) = self.metrics.take() {
            metrics.observe_advisory_lock(self.kind, Outcome::Failure, elapsed);
        }
    }
}

/// One `ORDER_LOCK` hold (#602): from the moment the lock was granted until
/// the guard is dropped, which each holder does once its transaction has
/// committed or rolled back. A transaction abandoned by an error drops the
/// guard as it unwinds, a moment before its queued `ROLLBACK` releases the
/// lock. Holds on an unattached ledger read no clock and record nothing; an
/// attached one reads the clock once more, after the grant.
pub(super) struct OrderHold<'a> {
    started: Option<(&'a Metrics, std::time::Instant)>,
    holder: OrderLockHolder,
}

impl OrderHold<'_> {
    /// Name the holder by what its transaction turned out to do, such as a
    /// settlement that confirmed its block for the first time.
    pub(super) fn relabel(&mut self, holder: OrderLockHolder) {
        self.holder = holder;
    }
}

/// An `ORDER_LOCK` that a server-side call takes itself (#711): migration
/// 032's `qbit_prism_append_share` takes the lock as its first statement
/// and reports, on the server's clock, how long it waited for it and how
/// long it held it before it returned, in its reply or its refusal. They are
/// recorded where the lock statement's wait and the start of its hold were:
/// the wait without the round trip the lock statement's own measure carried,
/// and the hold from the grant, which [`OrderHold`] then extends to the
/// COMMIT or ROLLBACK. A call that fails or is abandoned without that report,
/// and so without proof that it was granted the lock, is a failed wait of
/// the time it ran, as a lock statement's would be; one that failed past its
/// lock statement records neither ([`CalledOrderLock::granted_unmeasured`]).
pub(super) struct CalledOrderLock<'a> {
    wait: Option<WaitGuard<'a>>,
    holder: OrderLockHolder,
}

impl<'a> CalledOrderLock<'a> {
    /// Armed just before the call is sent.
    pub(super) fn arm(metrics: Option<&'a Metrics>, holder: OrderLockHolder) -> Self {
        Self {
            wait: metrics.map(|metrics| WaitGuard::arm(metrics, LockKind::Order)),
            holder,
        }
    }

    /// The call reported the lock granted after `waited`, and held it for
    /// `held` before it replied; the returned guard ends the hold.
    pub(super) fn granted(
        mut self,
        waited: std::time::Duration,
        held: std::time::Duration,
    ) -> OrderHold<'a> {
        let metrics = self.wait.take().and_then(WaitGuard::disarm);
        if let Some(metrics) = metrics {
            metrics.observe_advisory_lock(LockKind::Order, Outcome::Success, waited);
        }
        let now = std::time::Instant::now();
        OrderHold {
            started: metrics.map(|metrics| (metrics, now.checked_sub(held).unwrap_or(now))),
            holder: self.holder,
        }
    }

    /// The call failed past its lock statement without reporting: the wait
    /// did not fail, and neither it nor the hold is known here.
    pub(super) fn granted_unmeasured(mut self) {
        if let Some(wait) = self.wait.take() {
            wait.disarm();
        }
    }
}

impl Drop for OrderHold<'_> {
    fn drop(&mut self) {
        if let Some((metrics, granted)) = self.started.take() {
            metrics.observe_order_lock_hold(self.holder, granted.elapsed());
        }
    }
}

/// Take `ORDER_LOCK` in `connection`'s transaction as `holder`; see
/// [`OrderHold`].
pub(super) async fn lock_order<'a>(
    connection: &mut PgConnection,
    metrics: Option<&'a Metrics>,
    holder: OrderLockHolder,
) -> Result<OrderHold<'a>, sqlx::Error> {
    lock(connection, ORDER_LOCK, metrics).await?;
    Ok(OrderHold {
        started: metrics.map(|metrics| (metrics, std::time::Instant::now())),
        holder,
    })
}

/// The `LockKind` each advisory lock key records under, or `None` for a key
/// that is deliberately not observed.
fn lock_kind(key: i64) -> Option<LockKind> {
    match key {
        MIGRATION_LOCK => Some(LockKind::Migration),
        ORDER_LOCK => Some(LockKind::Order),
        SETTLEMENT_LOCK => Some(LockKind::Settlement),
        // not observed: no LockKind value; see #328
        super::fanout::CPFP_FUNDING_LOCK | super::archive::LIFECYCLE_LOCK => None,
        _ => {
            debug_assert!(false, "advisory lock key {key:#018x} has no LockKind");
            None
        }
    }
}

/// The error type is `sqlx::Error`, exactly what the raw statement returns, so
/// every call site's `?` converts as it did before this helper existed.
pub(super) async fn lock(
    connection: &mut PgConnection,
    key: i64,
    metrics: Option<&Metrics>,
) -> Result<(), sqlx::Error> {
    lock_with_scope(connection, key, metrics, false).await
}

pub(super) async fn session_lock(
    connection: &mut PgConnection,
    key: i64,
    metrics: Option<&Metrics>,
) -> Result<(), sqlx::Error> {
    lock_with_scope(connection, key, metrics, true).await
}

async fn lock_with_scope(
    connection: &mut PgConnection,
    key: i64,
    metrics: Option<&Metrics>,
    session: bool,
) -> Result<(), sqlx::Error> {
    // Time the advisory lock statement and nothing else: the clock starts
    // immediately before the wait begins.
    let guard = match (metrics, lock_kind(key)) {
        (Some(metrics), Some(kind)) => Some(WaitGuard::arm(metrics, kind)),
        _ => None,
    };
    let acquired = if session {
        // A blocking SELECT keeps a snapshot while waiting for the session
        // lock. Concurrent detach waits for older snapshots, so that waiter
        // could deadlock the very lifecycle command holding the lock.
        loop {
            match sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
                .bind(key)
                .fetch_one(&mut *connection)
                .await
            {
                Ok(true) => break Ok(()),
                Ok(false) => tokio::time::sleep(std::time::Duration::from_millis(25)).await,
                Err(error) => break Err(error),
            }
        }
    } else {
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(key)
            .execute(&mut *connection)
            .await
            .map(|_| ())
    };
    if let Some(guard) = guard {
        guard.complete(if acquired.is_ok() {
            Outcome::Success
        } else {
            Outcome::Failure
        });
    }
    acquired?;
    Ok(())
}

/// Begin a ledger transaction, timing the pool acquisition.
///
/// This is `Pool::begin` split in two around the timer (sqlx 0.8.6,
/// `pool/mod.rs`), so it is a drop-in replacement down to the error type. Only
/// `acquire` is timed: the `BEGIN` round trip stays outside the timer, so these
/// observations keep the same meaning as the metrics collector's own.
pub(super) async fn begin(
    pool: &PgPool,
    metrics: Option<&Metrics>,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    shielded_begin(time_pool_acquire(metrics, pool.acquire()).await?).await
}

/// `BEGIN` on a checked-out connection, in a task of its own so that the
/// caller's cancellation cannot leave the server's transaction behind.
///
/// SQLx 0.8.6 (`sqlx-postgres/src/transaction.rs`, `PgTransactionManager::begin`)
/// writes `BEGIN`, awaits its reply and only then counts the transaction
/// (`transaction_depth`); the guard it drops on cancellation rolls back
/// nothing at depth 0. A future dropped between the write and the reply, at
/// the share-commit deadline, a miner disconnect or any `tokio::time::timeout`
/// around a ledger call, hands the connection back to the pool with a
/// transaction open on the server that the client never learned about: the
/// pool's release ping consumes the reply, and the next checkout's `BEGIN`
/// lands inside that transaction, which PostgreSQL reports as `there is
/// already a transaction in progress` (#482). Running the round trip in its
/// own task detaches it from the caller: an aborted or dropped caller lets
/// the task read the reply, and the transaction the task then drops queues
/// the `ROLLBACK` that the pool return flushes before the connection is
/// offered again. On the successful path nothing changes: one `BEGIN`, the
/// same connection, no further statement. The task is joined, never
/// spawned-and-forgotten, so a panic in it propagates as it did before.
/// A transaction opened by a statement other than `BEGIN` uses
/// [`CustomBegin`] instead.
pub(crate) async fn shielded_begin(
    connection: PoolConnection<Postgres>,
) -> Result<Transaction<'static, Postgres>, sqlx::Error> {
    match tokio::spawn(Transaction::begin(connection, None)).await {
        Ok(began) => began,
        Err(join) if join.is_panic() => std::panic::resume_unwind(join.into_panic()),
        // Only a runtime that is shutting down cancels the task; the
        // connection it held is closed rather than returned, and the caller
        // sees the same kind of error a closed socket would give it.
        Err(join) => Err(sqlx::Error::Io(std::io::Error::other(join))),
    }
}

/// A checked-out connection whose transaction is opened by a statement of
/// the caller's (`BEGIN` and what the transaction sets, in one simple query),
/// retired rather than offered to the next checkout unless that statement
/// completed (#872).
///
/// [`shielded_begin`]'s task cannot cover such a statement. SQLx 0.8.6's
/// `Transaction::begin` takes the connection by value, and its guard rolls
/// back nothing until the reply is read (`transaction_depth` 0). A statement
/// whose `BEGIN` ran but whose `SET LOCAL` the server refused, or that a
/// cancel request reached between the two, would hand the pool a connection
/// whose server side is in an aborted transaction, and every statement of
/// every later checkout on it would fail until it is closed. A caller
/// cancelled between the write and the reply would hand it one whose server
/// side is in a transaction, and our `SET LOCAL`, that the client never
/// counted (#482). So the transaction borrows the connection here, and
/// `Drop` takes it out of the pool once the statement has been handed to
/// SQLx unless its reply was read whole, as the share append's
/// `AppendConnection` does. A guard dropped before that, with nothing sent,
/// returns its connection to the pool as it was. On the successful path
/// nothing changes: one round trip, the same connection, and the
/// transaction's own drop queues its `ROLLBACK` as for any other.
pub(super) struct CustomBegin {
    /// Taken by `Drop`; present for the guard's whole life before that.
    connection: Option<PoolConnection<Postgres>>,
    /// Whether the statement was handed to SQLx to send.
    sent: bool,
    /// Whether the statement's reply was read whole, `ReadyForQuery`
    /// included, with the server in a transaction.
    began: bool,
}

/// How long a retired connection's graceful close may take before its
/// socket is simply dropped, as SQLx bounds its own close on drop.
const RETIRE_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

impl CustomBegin {
    pub(super) fn checked_out(connection: PoolConnection<Postgres>) -> Self {
        Self {
            connection: Some(connection),
            sent: false,
            began: false,
        }
    }

    /// Open the transaction with `statement`. It starts with `BEGIN`, and the
    /// rest of it must end with the transaction (`SET LOCAL`) and return no
    /// rows: SQLx sends it as one simple query and reads its replies only up
    /// to `ReadyForQuery`, so a row would be read and discarded, and anything
    /// that outlived the transaction (a session `SET`, a lock taken for the
    /// session) would outlive this guard's retirement check too.
    pub(super) async fn custom_begin(
        &mut self,
        statement: String,
    ) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
        let connection = self.connection.as_mut().expect("custom begin connection");
        self.sent = true;
        let transaction = Transaction::begin(&mut **connection, Some(statement.into())).await?;
        self.began = true;
        Ok(transaction)
    }
}

impl Drop for CustomBegin {
    fn drop(&mut self) {
        let Some(connection) = self.connection.take() else {
            return;
        };
        if self.began || !self.sent {
            // Back to the pool, which flushes the transaction's queued
            // `ROLLBACK` (or an unread `COMMIT` reply) before offering it;
            // or never used, as it was checked out.
            drop(connection);
            return;
        }
        // `detach` leaves the pool at once, size and permit included, so the
        // pool opens a replacement and never sees this connection again. The
        // close sends `Terminate`; without a runtime to run it, dropping the
        // raw connection closes the socket. Either way the server ends the
        // session and aborts whatever transaction it held.
        let raw = connection.detach();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ =
                    tokio::time::timeout(RETIRE_CLOSE_TIMEOUT, sqlx::Connection::close(raw)).await;
            });
        }
    }
}

/// When the cluster row's payout revision is served: the cluster is not
/// halted and this is a writable primary. [`Ledger::payout_revision`] and
/// the health read (#664) share it.
pub(super) const SERVING: &str =
    "fatal_error IS NULL AND NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";

/// The write guard's reads, from the cluster row aliased `c`, which
/// [`check_writable`] refuses on. [`writable`], [`writable_unless_held`] and
/// the share append's first statement (`Ledger::append_first_read_sql`,
/// #711) share them, so a new halt condition reaches all three.
pub(super) const WRITABLE_COLUMNS: &str = "c.fatal_error,EXISTS(SELECT 1 FROM qbit_ledger_writer_lease WHERE lease_expires_at>clock_timestamp()) AS legacy_live";

pub(super) fn check_writable(row: &PgRow) -> Result<()> {
    let fatal: Option<String> = row.try_get("fatal_error")?;
    if let Some(error) = fatal {
        bail!("cluster halted: {error}");
    }
    ensure!(
        !row.try_get::<bool, _>("legacy_live")?,
        "live legacy Python writer lease"
    );
    Ok(())
}

pub(super) async fn writable(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    let row = sqlx::query(&format!(
        "SELECT {WRITABLE_COLUMNS} FROM qbit_prism_cluster c WHERE c.singleton"
    ))
    .fetch_one(&mut **tx)
    .await?;
    check_writable(&row)
}

/// [`writable`], also reading the cluster's block submission hold (#664), in
/// the same one statement. Every candidate claim, fanout claim and offer
/// reservation starts with it in place of `writable`, so none is made while
/// the hold is set. With `fence` the hold row is read `FOR SHARE`, which
/// `submission-hold set` waits for under its `FOR UPDATE` lock: a hold
/// commits either before a reservation, which then sees it, or after the
/// reservation has committed. Nothing else locks that row, and the fence
/// takes no lock on the cluster row, so it never waits for a landing or blob
/// GC holding that.
pub(super) async fn writable_unless_held(
    tx: &mut Transaction<'_, Postgres>,
    fence: bool,
) -> Result<Option<super::SubmissionHold>> {
    let row = sqlx::query(&format!(
        "SELECT {WRITABLE_COLUMNS},{} FROM qbit_prism_cluster c CROSS JOIN qbit_prism_submission_hold h WHERE c.singleton AND h.singleton{}",
        super::submission_hold::HOLD_COLUMNS,
        if fence { " FOR SHARE OF h" } else { "" }
    ))
    .fetch_one(&mut **tx)
    .await?;
    check_writable(&row)?;
    super::SubmissionHold::from_row(&row)
}

/// Take the cluster row's exclusive lock before an authority write.
///
/// Every writer of `payout_revision`, `config_fingerprint` or `fatal_error`
/// holds this (or its own `SELECT … FOR UPDATE` on the row) before its
/// `UPDATE`, so a job-persistence transaction can fence authority with
/// `FOR KEY SHARE`: that lock conflicts with `FOR UPDATE` and with blob GC's
/// exclusive fence, but not with the snapshot anchor's `ledger_clock_ms`
/// `UPDATE`, which changes no key column and is not an authority write. A
/// bare `UPDATE` of a non-key column would take `FOR NO KEY UPDATE` and slip
/// past a `KEY SHARE` fence, which is why authority writers never rely on the
/// `UPDATE`'s own lock. The `*_waits_for_a_job_cohort_fence` tests hold that
/// contract for every writer, and `authority_writers_lock_the_cluster_row_first`
/// scans for a bare authority `UPDATE`.
pub(super) async fn lock_cluster_authority(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SELECT singleton FROM qbit_prism_cluster WHERE singleton FOR UPDATE")
        .fetch_one(&mut **tx)
        .await?;
    Ok(())
}

/// [`require_revision`] refused a write: the payout revision moved from
/// `expected`, the one its caller observed, to `current` before the write's
/// transaction read it. It is raised before that transaction's first write,
/// so the refused transaction rolls back having changed nothing, and a caller
/// may observe again and write at the new revision (#630).
#[derive(Debug)]
pub struct ObservedRevisionChanged {
    pub expected: i64,
    pub current: i64,
}

impl std::fmt::Display for ObservedRevisionChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("payout revision changed while observing chain state")
    }
}

impl std::error::Error for ObservedRevisionChanged {}

pub(super) async fn require_revision(
    tx: &mut Transaction<'_, Postgres>,
    expected: i64,
) -> Result<()> {
    let current: i64 =
        sqlx::query_scalar("SELECT payout_revision FROM qbit_prism_cluster WHERE singleton")
            .fetch_one(&mut **tx)
            .await?;
    if current != expected {
        return Err(ObservedRevisionChanged { expected, current }.into());
    }
    Ok(())
}

#[cfg(test)]
mod lock_kind_tests {
    use super::*;

    /// Every key the ledger takes maps to its own label, and the one key with
    /// no label value stays unobserved rather than borrowing another's.
    #[test]
    fn every_advisory_lock_key_maps_to_its_own_label_or_to_none() {
        assert_eq!(lock_kind(MIGRATION_LOCK), Some(LockKind::Migration));
        assert_eq!(lock_kind(ORDER_LOCK), Some(LockKind::Order));
        assert_eq!(lock_kind(SETTLEMENT_LOCK), Some(LockKind::Settlement));
        assert_eq!(lock_kind(super::super::fanout::CPFP_FUNDING_LOCK), None);
        assert_eq!(lock_kind(super::super::archive::LIFECYCLE_LOCK), None);
    }
}
