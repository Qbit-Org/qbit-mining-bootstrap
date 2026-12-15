//! One PostgreSQL database per ledger test fixture.
//!
//! PostgreSQL scopes advisory locks to a database, not a schema, so fixtures
//! that shared one database queued on each other's migration, order and
//! settlement keys. A fixture here owns a generated database, keeps its own
//! schema on `search_path` inside it, and drops the database however the test
//! ends: `close`, a failed setup, an early return, a panic or a cancellation.
use anyhow::{anyhow, ensure, Context, Result};
use percent_encoding::percent_decode_str;
use sqlx::{postgres::PgPoolOptions, Connection, PgConnection, PgPool};
use std::fmt;
use std::io::Write;
use std::time::{Duration, Instant};

/// Bounds every cleanup that runs from a fresh session.
const CLEANUP_WAIT: Duration = Duration::from_secs(10);
/// How long cleanup waits for the fixture's old admin session to end.
const SESSION_END_MS: i64 = 5_000;
/// Bounds a whole copy, from the call: the wait for the template's sessions,
/// ending those that stay, and every CREATE DATABASE it sends.
const COPY_LIMIT: Duration = Duration::from_secs(30);
/// How long a copy lets the template's sessions end on their own.
const COPY_GRACE: Duration = Duration::from_secs(10);
/// How often a copy looks at its template again.
const COPY_POLL: Duration = Duration::from_millis(100);

/// The admin session that sent CREATE DATABASE, as the server identifies it,
/// so cleanup ends exactly that session and never one that reused its PID.
#[derive(Clone)]
struct Session {
    pid: i32,
    started: String,
}

pub struct FixtureDatabase {
    /// One connection to the maintenance database named by the gate's URL:
    /// it creates and drops the fixture database, and tests may read
    /// cluster-wide catalogs through it.
    pub admin: PgPool,
    /// The gate's URL. It may hold a password, so no message prints it.
    raw: String,
    session: Session,
    name: String,
    pub schema: String,
    /// The fixture database, with `search_path` set to `schema`.
    pub url: String,
    /// Whether the database may exist and has not been cleaned up yet.
    armed: bool,
    /// CREATE DATABASE failed without a server error, so its reply was lost
    /// and `session` may still be running it. A drop from any other session
    /// could run before that CREATE commits and miss the database.
    creation_unknown: bool,
}

/// A generated identifier: a lowercase letter, then lowercase letters, digits
/// and `_`, at most 63 bytes. PostgreSQL never truncates it, and it can be
/// double-quoted without escaping.
pub fn identifier(name: &str) -> Result<&str> {
    let mut bytes = name.bytes();
    ensure!(
        name.len() <= 63
            && bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
            && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'),
        "{name:?} is not a generated PostgreSQL identifier"
    );
    Ok(name)
}

/// The database and schema names for a new fixture.
pub fn generated_names(schema_prefix: &str) -> (String, String) {
    let id = uuid::Uuid::new_v4().simple();
    (
        format!("prism_fixture_{id}"),
        format!("{schema_prefix}{id}"),
    )
}

/// Validates the gate's URL and derives the fixture's from it: the same
/// server, credentials and connection options, the fixture database as the
/// path, and `search_path` appended last so it overrides any earlier
/// `options` value.
pub fn fixture_url(raw: &str, database: &str, schema: &str) -> Result<String> {
    // url's parse errors never quote the input.
    let mut url = url::Url::parse(raw)
        .map_err(|error| anyhow!("the test database URL is not a valid URL: {error}"))?;
    ensure!(
        matches!(url.scheme(), "postgres" | "postgresql") && !url.cannot_be_a_base(),
        "the test database URL must be a postgres:// or postgresql:// URL"
    );
    // sqlx lets a dbname parameter override the path, which would put every
    // fixture back in the maintenance database.
    ensure!(
        !url.query_pairs().any(|(key, _)| key == "dbname"),
        "the test database URL must name its database in the path, not with dbname="
    );
    let maintenance = percent_decode_str(url.path().trim_start_matches('/'))
        .decode_utf8()
        .context("the test database URL's database name is not UTF-8")?;
    ensure!(
        !is_template(&maintenance),
        "the test database URL names {maintenance}; fixtures copy template1, which no other session may be using, so connect through a maintenance database such as postgres"
    );
    url.set_path(&format!("/{}", identifier(database)?));
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={}", identifier(schema)?));
    Ok(url.into())
}

fn is_template(database: &str) -> bool {
    matches!(database, "template0" | "template1")
}

fn drop_statement(name: &str) -> String {
    // FORCE ends sessions a test left in this database; it touches no other.
    format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)")
}

/// A session `pg_stat_activity` lists on a copy's template database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TemplateSession {
    pub pid: i32,
    /// `backend_start`, so a copy ends exactly this session and never one
    /// that reused its PID.
    pub started: String,
    /// None when this role may not see it: see `holds_template`.
    pub backend_type: Option<String>,
    pub application_name: String,
    pub state: String,
    pub query: String,
}

impl TemplateSession {
    /// Whether the copy waits for this session and, after the grace, ends
    /// it. It leaves two kinds to CREATE DATABASE ... TEMPLATE, neither
    /// waited for nor ended:
    /// - An autovacuum worker. PostgreSQL's CountOtherDBBackends, which waits
    ///   up to 5 s for every other session in 50 passes 100 ms apart, sends
    ///   SIGTERM to each autovacuum worker on the template on every pass.
    ///   Only a superuser may end one from SQL, too.
    /// - A session whose backend type this role may not see: without
    ///   superuser or pg_read_all_stats, `pg_stat_activity` shows no backend
    ///   type, start or state for other roles' sessions or for any
    ///   autovacuum worker. If it is a client, CREATE DATABASE refuses with
    ///   55006 and the copy sends it again until its limit.
    fn holds_template(&self) -> bool {
        self.backend_type
            .as_deref()
            .is_some_and(|kind| kind != "autovacuum worker")
    }

    fn backend_type(&self) -> &str {
        self.backend_type
            .as_deref()
            .unwrap_or("backend type not visible to this role")
    }

    fn is(&self, other: &Self) -> bool {
        self.pid == other.pid && self.started == other.started
    }
}

impl fmt::Display for TemplateSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pid {} ({}", self.pid, self.backend_type())?;
        if !self.application_name.is_empty() {
            write!(f, " {:?}", self.application_name)?;
        }
        match (self.state.is_empty(), self.query.is_empty()) {
            (true, true) => write!(f, ")"),
            (true, false) => write!(f, ": {})", self.query),
            (false, true) => write!(f, ", {})", self.state),
            (false, false) => write!(f, ", {}: {})", self.state, self.query),
        }
    }
}

/// What a copy does next.
#[derive(Debug, PartialEq, Eq)]
pub enum TemplateCopyStep {
    /// Nothing CREATE DATABASE refuses for is on the template: send it.
    Create,
    /// Sessions hold the template, but the grace has not passed, or this
    /// copy has tried to end each of them and they are still listed.
    Wait,
    /// End these: they hold the template past the grace, and this copy has
    /// not tried to end them yet.
    End(Vec<TemplateSession>),
    /// The limit has passed.
    GiveUp,
}

/// A copy's next step, from the sessions `listed` on its template, the ones
/// it has `tried` to end, and the time since it began.
pub fn template_copy_step(
    listed: &[TemplateSession],
    tried: &[TemplateSession],
    elapsed: Duration,
    grace: Duration,
    limit: Duration,
) -> TemplateCopyStep {
    if elapsed >= limit {
        return TemplateCopyStep::GiveUp;
    }
    let holding: Vec<&TemplateSession> = listed.iter().filter(|s| s.holds_template()).collect();
    if holding.is_empty() {
        return TemplateCopyStep::Create;
    }
    if elapsed < grace {
        return TemplateCopyStep::Wait;
    }
    let fresh: Vec<TemplateSession> = holding
        .into_iter()
        .filter(|session| !tried.iter().any(|done| done.is(session)))
        .cloned()
        .collect();
    if fresh.is_empty() {
        TemplateCopyStep::Wait
    } else {
        TemplateCopyStep::End(fresh)
    }
}

/// Why a copy of `template` to `copy` ran out of time, as it last saw it:
/// each session still on the template, the sessions it ended, and the
/// server's last refusal of CREATE DATABASE, if it sent one.
pub fn template_copy_refusal(
    copy: &str,
    template: &str,
    limit: Duration,
    listed: &[TemplateSession],
    ended: &[TemplateSession],
    refused: Option<&str>,
) -> String {
    let still = if listed.is_empty() {
        "no session".to_owned()
    } else {
        listed
            .iter()
            .map(|session| {
                let note = if ended.iter().any(|done| done.is(session)) {
                    " [ended by this copy, not gone yet]"
                } else if session.backend_type.is_none() {
                    " [left to CREATE DATABASE: this role cannot see its backend type]"
                } else if !session.holds_template() {
                    " [left to CREATE DATABASE, which ends it]"
                } else {
                    ""
                };
                format!("{session}{note}")
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let ended = if ended.is_empty() {
        "none".to_owned()
    } else {
        ended
            .iter()
            .map(|session| format!("pid {} ({})", session.pid, session.backend_type()))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let last = match refused {
        Some(refusal) => format!("the last CREATE DATABASE was refused: {refusal}"),
        None => "no CREATE DATABASE was sent".to_owned(),
    };
    format!(
        "could not copy {template} to {copy} within {limit:?}; still on {template}: {still}; ended by this copy: {ended}; {last}"
    )
}

/// The server's refusal of a CREATE DATABASE that a later attempt may get
/// past: SQLSTATE 55006, a session on the template, or 57014, the copy's own
/// limit as `statement_timeout`. Either is a server answer, so the CREATE
/// rolled back and created nothing.
fn create_refusal(error: &sqlx::Error) -> Option<String> {
    let error = error.as_database_error()?;
    if !matches!(error.code().as_deref(), Some("55006" | "57014")) {
        return None;
    }
    Some(
        match error
            .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
            .and_then(|error| error.detail())
        {
            Some(detail) => format!("{} ({detail})", error.message()),
            None => error.message().to_owned(),
        },
    )
}

/// How a CREATE DATABASE that did not succeed went wrong.
enum CreateFailure {
    /// The statement's own error: its SQLSTATE says what happened, and an
    /// error without a server reply leaves open whether the database exists.
    Statement(sqlx::Error),
    /// Anything else, whose outcome is known: nothing was created, or the
    /// copy exists and the armed fixture drops it.
    Known(anyhow::Error),
}

impl CreateFailure {
    fn known(error: sqlx::Error) -> Self {
        Self::Known(error.into())
    }
}

/// A copy under way.
struct TemplateCopy<'a> {
    template: &'a str,
    started: Instant,
    grace: Duration,
    limit: Duration,
}

impl TemplateCopy<'_> {
    fn left(&self) -> Duration {
        self.limit.saturating_sub(self.started.elapsed())
    }

    /// Sends `statement`, which creates `copy` from the template, once
    /// nothing CREATE DATABASE refuses for is on the template: it waits out
    /// the grace for the sessions there, then ends the ones that stay, and
    /// any that arrive later. A refused CREATE created nothing, so it is sent
    /// again under the same name, as long as the limit allows.
    async fn create_template_copy(
        &self,
        connection: &mut PgConnection,
        copy: &str,
        statement: &str,
    ) -> Result<(), CreateFailure> {
        // The sessions sent an end, and those it reached. Each is sent one
        // once, so a row the end does not match is not sent another every
        // 100 ms.
        let mut tried: Vec<TemplateSession> = Vec::new();
        let mut ended: Vec<TemplateSession> = Vec::new();
        let mut refused: Option<String> = None;
        loop {
            let listed = self
                .template_sessions(connection)
                .await
                .map_err(CreateFailure::known)?;
            let elapsed = self.started.elapsed();
            match template_copy_step(&listed, &tried, elapsed, self.grace, self.limit) {
                TemplateCopyStep::Create => match self
                    .create_template_copy_once(connection, statement)
                    .await?
                {
                    None => return Ok(()),
                    Some(refusal) => refused = Some(refusal),
                },
                TemplateCopyStep::End(sessions) => {
                    eprintln!(
                        "fixture copy: ending {} session(s) still on {} after {elapsed:?}: {}",
                        sessions.len(),
                        self.template,
                        sessions
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                    let signalled = self
                        .end_template_sessions(connection, &sessions)
                        .await
                        .map_err(CreateFailure::known)?;
                    for session in sessions {
                        if signalled.contains(&session.pid) {
                            ended.push(session.clone());
                        }
                        tried.push(session);
                    }
                }
                TemplateCopyStep::Wait => {}
                TemplateCopyStep::GiveUp => {
                    return Err(CreateFailure::Known(anyhow!(template_copy_refusal(
                        copy,
                        self.template,
                        self.limit,
                        &listed,
                        &ended,
                        refused.as_deref(),
                    ))))
                }
            }
            tokio::time::sleep(COPY_POLL.min(self.left())).await;
        }
    }

    /// One CREATE DATABASE, with what is left of the limit as its
    /// `statement_timeout`: one that waits on the template still ends by the
    /// limit, with a server answer, so it never leaves a half-made copy.
    /// Returns the server's refusal, or None once the copy exists.
    async fn create_template_copy_once(
        &self,
        connection: &mut PgConnection,
        statement: &str,
    ) -> Result<Option<String>, CreateFailure> {
        let left = self.left().max(Duration::from_millis(1));
        sqlx::raw_sql(&format!("SET statement_timeout = {}", left.as_millis()))
            .execute(&mut *connection)
            .await
            .map_err(CreateFailure::known)?;
        let refusal = match sqlx::raw_sql(statement).execute(&mut *connection).await {
            Ok(_) => None,
            Err(error) => match create_refusal(&error) {
                Some(refusal) => Some(refusal),
                None => {
                    // After a server error the session still answers, so it
                    // is reset for the drop that follows; a failed reset only
                    // sends that drop to a fresh session. Without a server
                    // reply nothing more is sent on it.
                    if error.as_database_error().is_some() {
                        let _ = sqlx::raw_sql("RESET statement_timeout")
                            .execute(&mut *connection)
                            .await;
                    }
                    return Err(CreateFailure::Statement(error));
                }
            },
        };
        // The admin connection drops the database later, with no limit.
        if let Err(error) = sqlx::raw_sql("RESET statement_timeout")
            .execute(&mut *connection)
            .await
        {
            let error = anyhow::Error::from(error);
            return Err(CreateFailure::Known(match refusal {
                Some(refusal) => error.context(format!(
                    "resetting statement_timeout after CREATE DATABASE was refused: {refusal}"
                )),
                None => {
                    error.context("resetting statement_timeout after CREATE DATABASE made the copy")
                }
            }));
        }
        Ok(refusal)
    }

    async fn template_sessions(
        &self,
        connection: &mut PgConnection,
    ) -> sqlx::Result<Vec<TemplateSession>> {
        let rows: Vec<(i32, String, Option<String>, String, String, String)> = sqlx::query_as(
            "SELECT pid,coalesce(backend_start::text,''),backend_type,\
             coalesce(application_name,''),coalesce(state,''),left(coalesce(query,''),160) \
             FROM pg_stat_activity WHERE datname=$1 AND pid<>pg_backend_pid() ORDER BY pid",
        )
        .bind(self.template)
        .fetch_all(&mut *connection)
        .await?;
        Ok(rows
            .into_iter()
            .map(
                |(pid, started, backend_type, application_name, state, query)| TemplateSession {
                    pid,
                    started,
                    backend_type,
                    application_name,
                    state,
                    query,
                },
            )
            .collect())
    }

    /// Sends each of `sessions` that is still on the template SIGTERM and
    /// returns the PIDs that took it.
    async fn end_template_sessions(
        &self,
        connection: &mut PgConnection,
        sessions: &[TemplateSession],
    ) -> sqlx::Result<Vec<i32>> {
        let pids: Vec<i32> = sessions.iter().map(|session| session.pid).collect();
        let starts: Vec<String> = sessions
            .iter()
            .map(|session| session.started.clone())
            .collect();
        // In the select list, so only a row the join matched is signalled.
        let signalled: Vec<(i32, bool)> = sqlx::query_as(
            "SELECT a.pid,pg_terminate_backend(a.pid) FROM pg_stat_activity a \
             JOIN unnest($2::int4[],$3::text[]) AS s(pid,started) \
             ON a.pid=s.pid AND a.backend_start::text=s.started WHERE a.datname=$1",
        )
        .bind(self.template)
        .bind(&pids)
        .bind(&starts)
        .fetch_all(&mut *connection)
        .await?;
        Ok(signalled
            .into_iter()
            .filter_map(|(pid, signalled)| signalled.then_some(pid))
            .collect())
    }
}

impl FixtureDatabase {
    /// Creates a fixture database and a `schema_prefix` schema inside it.
    /// `raw` is the URL the calling test's gate returned.
    pub async fn open(raw: &str, schema_prefix: &str) -> Result<Self> {
        let (name, schema) = generated_names(schema_prefix);
        Self::open_named(raw, &name, &schema).await
    }

    /// `open` with a given schema, so a regression can make setup fail after
    /// the database exists. `name` must have the generated fixture form, and a
    /// name that is already taken is refused without dropping anything.
    pub async fn open_named(raw: &str, name: &str, schema: &str) -> Result<Self> {
        Self::create(raw, name, schema, None).await
    }

    /// A physical copy of this fixture's database, as a fixture of its own
    /// with the same schema: `CREATE DATABASE ... TEMPLATE`, which refuses
    /// while any session is connected to this database, so callers close
    /// their pools to it first. A session still there after 10 s is
    /// background work the caller no longer owns, which a busy server can
    /// take long to see go: the copy ends it, naming it on stderr. The copy
    /// fails after 30 s, saying what was still in the way.
    pub async fn copy(&self, raw: &str) -> Result<Self> {
        self.copy_within(raw, COPY_GRACE, COPY_LIMIT).await
    }

    /// `copy`, ending what stays on this database after `grace` and failing
    /// after `limit`, so a regression can run out of time quickly.
    pub async fn copy_within(&self, raw: &str, grace: Duration, limit: Duration) -> Result<Self> {
        let source = TemplateCopy {
            template: &self.name,
            started: Instant::now(),
            grace,
            limit,
        };
        let (name, _) = generated_names("copy_");
        Self::create(raw, &name, &self.schema, Some(source)).await
    }

    async fn create(
        raw: &str,
        name: &str,
        schema: &str,
        source: Option<TemplateCopy<'_>>,
    ) -> Result<Self> {
        ensure!(
            name.strip_prefix("prism_fixture_").is_some_and(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            }),
            "{name:?} is not a generated fixture database name"
        );
        let url = fixture_url(raw, name, schema)?;
        let statement = match &source {
            Some(source) => format!(
                "CREATE DATABASE \"{name}\" TEMPLATE \"{}\"",
                identifier(source.template)?
            ),
            None => format!("CREATE DATABASE \"{name}\""),
        };
        let admin = PgPoolOptions::new().max_connections(1).connect(raw).await?;
        let mut connection = match admin.acquire().await {
            Ok(connection) => connection,
            Err(error) => {
                admin.close().await;
                return Err(error.into());
            }
        };
        let probe = sqlx::query_as::<_, (i32, String, String, bool)>(
            "SELECT a.pid, a.backend_start::text, d.datname::text, d.datistemplate FROM pg_stat_activity a, pg_database d WHERE a.pid=pg_backend_pid() AND d.datname=current_database()",
        )
        .fetch_one(&mut *connection)
        .await;
        // The URL check cannot see a database the environment chose.
        let session = match probe {
            Ok((pid, started, maintenance, template))
                if !template && !is_template(&maintenance) =>
            {
                Session { pid, started }
            }
            outcome => {
                drop(connection);
                admin.close().await;
                return Err(match outcome {
                    Ok((_, _, maintenance, _)) => anyhow!(
                        "the test database URL reaches template database {maintenance}; connect through a maintenance database such as postgres"
                    ),
                    Err(error) => error.into(),
                });
            }
        };
        // Armed before CREATE DATABASE is sent: if this future is dropped or
        // the reply is lost, the database may exist, and Drop reconciles it.
        let mut fixture = Self {
            admin,
            raw: raw.to_owned(),
            session,
            name: name.to_owned(),
            schema: schema.to_owned(),
            url,
            armed: true,
            creation_unknown: false,
        };
        let created = match &source {
            Some(source) => {
                source
                    .create_template_copy(&mut connection, name, &statement)
                    .await
            }
            None => sqlx::raw_sql(&statement)
                .execute(&mut *connection)
                .await
                .map(drop)
                .map_err(CreateFailure::Statement),
        };
        // Return the pool's only connection before any cleanup needs it.
        drop(connection);
        let error = match created {
            Ok(()) => None,
            Err(CreateFailure::Known(error)) => return Err(fixture.abandon(error).await),
            Err(CreateFailure::Statement(error)) => Some(error),
        };
        if let Some(error) = error {
            let code = error
                .as_database_error()
                .and_then(|error| error.code())
                .map(|code| code.into_owned());
            let error = anyhow::Error::from(error);
            let error = match code.as_deref() {
                // The name is taken, so this fixture created nothing and must
                // not drop a database it does not own.
                Some("42P04") => {
                    fixture.armed = false;
                    fixture.admin.close().await;
                    return Err(error.context(format!(
                        "fixture database {name} already exists; it was left untouched"
                    )));
                }
                Some("42501") => error.context(
                    "ledger fixtures create one database each, so the test database role needs CREATEDB",
                ),
                Some("55006") => error.context(format!(
                    "CREATE DATABASE copies {}, so no other session may be connected to it",
                    source.as_ref().map_or("template1", |source| source.template)
                )),
                // The server answered, so the CREATE rolled back.
                Some(_) => error.context(format!("creating fixture database {name}")),
                // No server answer: the CREATE may still commit.
                None => {
                    fixture.creation_unknown = true;
                    error.context(format!(
                        "creating fixture database {name} ended without a server reply, so whether it exists is unknown"
                    ))
                }
            };
            return Err(fixture.abandon(error).await);
        }
        if source.is_some() {
            // The copy holds the template's schema already.
            return Ok(fixture);
        }
        let schema_created = async {
            let mut connection = PgConnection::connect(&fixture.url).await?;
            let created = sqlx::raw_sql(&format!("CREATE SCHEMA \"{schema}\""))
                .execute(&mut connection)
                .await;
            let closed = connection.close().await;
            created?;
            closed?;
            anyhow::Ok(())
        }
        .await;
        match schema_created {
            Ok(()) => Ok(fixture),
            Err(error) => Err(fixture
                .abandon(error.context(format!("creating schema {schema}")))
                .await),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Drops the database. Callers close the pools they own first; FORCE ends
    /// any session a test left behind. A test error wins over a cleanup
    /// error, which is then attached to it as context.
    pub async fn close(self, result: Result<()>) -> Result<()> {
        match result {
            Ok(()) => {
                let mut fixture = self;
                fixture.drop_database().await
            }
            Err(error) => Err(self.abandon(error).await),
        }
    }

    /// Drops the database after `error` and returns `error`, with any
    /// cleanup failure attached as context.
    pub async fn abandon(mut self, error: anyhow::Error) -> anyhow::Error {
        match self.drop_database().await {
            Ok(()) => error,
            Err(cleanup) => error.context(format!(
                "removal of fixture database {} could not be confirmed: {cleanup:#}",
                self.name
            )),
        }
    }

    async fn drop_database(&mut self) -> Result<()> {
        let outcome = if self.creation_unknown {
            // The admin pool may already hold a new session whose drop would
            // find nothing while the original CREATE is still running, so end
            // that session before looking for the database.
            drop_from_fresh_session(&self.raw, &self.name, &self.session).await
        } else {
            match sqlx::raw_sql(&drop_statement(&self.name))
                .execute(&self.admin)
                .await
            {
                Ok(_) => Ok(()),
                // The admin session may have been lost mid-statement. The drop
                // is idempotent and names only this fixture's database, so
                // repeat it from a fresh session.
                Err(error) => drop_from_fresh_session(&self.raw, &self.name, &self.session)
                    .await
                    .map_err(|retry| {
                        anyhow::Error::from(error).context(format!(
                            "the retry from a fresh session also failed: {retry:#}"
                        ))
                    }),
            }
        };
        // Disarm only once the database is gone: a failed or cancelled cleanup
        // leaves Drop its bounded fallback.
        if outcome.is_ok() {
            self.armed = false;
        }
        self.admin.close().await;
        outcome
    }
}

/// Drops `name` over a new connection, after ending the fixture's admin
/// session: a CREATE DATABASE whose reply was lost may still be running there,
/// and a drop that ran before it committed would miss the database.
async fn drop_from_fresh_session(raw: &str, name: &str, session: &Session) -> Result<()> {
    tokio::time::timeout(CLEANUP_WAIT, async {
        let mut connection = PgConnection::connect(raw).await?;
        let ended: Option<bool> = sqlx::query_scalar(
            "SELECT pg_terminate_backend(pid, $3) FROM pg_stat_activity WHERE pid=$1 AND backend_start::text=$2",
        )
        .bind(session.pid)
        .bind(&session.started)
        .bind(SESSION_END_MS)
        .fetch_optional(&mut connection)
        .await?;
        ensure!(
            ended != Some(false),
            "the fixture's admin session did not end within {SESSION_END_MS} ms"
        );
        sqlx::raw_sql(&drop_statement(name))
            .execute(&mut connection)
            .await?;
        connection.close().await?;
        Ok(())
    })
    .await
    .with_context(|| {
        format!("cleanup did not finish within {CLEANUP_WAIT:?}; the server may still complete it")
    })?
}

impl Drop for FixtureDatabase {
    /// The fallback for a fixture that was never closed. It must not rely on
    /// the test's runtime, which may be shutting down, so it runs on its own
    /// thread and runtime, and it never panics.
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let (raw, name, session) = (self.raw.clone(), self.name.clone(), self.session.clone());
        let fallback = move || -> Result<()> {
            let thread = std::thread::Builder::new()
                .name("fixture-database-drop".into())
                .spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?
                        .block_on(drop_from_fresh_session(&raw, &name, &session))
                })?;
            thread
                .join()
                .map_err(|_| anyhow!("the drop thread panicked"))?
        };
        // A multi-thread runtime hands this worker's other tasks elsewhere
        // while it waits; a current-thread runtime has nothing else to run.
        let outcome = match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(fallback)
            }
            _ => fallback(),
        };
        if let Err(error) = outcome {
            let _ = writeln!(
                std::io::stderr(),
                "ledger fixture: removal of database {} could not be confirmed: {error:#}",
                self.name
            );
        }
    }
}
