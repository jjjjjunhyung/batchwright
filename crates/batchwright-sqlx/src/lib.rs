//! Keeps the runs of [`batchwright`] jobs in PostgreSQL, through sqlx.
//!
//! ```no_run
//! use batchwright::{Cx, Job, Result};
//! use batchwright_sqlx::{Pg, PgTx, pool_options};
//!
//! async fn job(cx: Cx<PgTx>) -> Result<()> {
//!     cx.step("old orders").tx(async |tx| {
//!         sqlx::query("delete from orders where at < now() - interval '1 year'").execute(&mut **tx).await?;
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! # async fn start() -> Result<()> {
//! let store = Pg::new(pool_options().connect("postgres://localhost/shop").await?);
//! store.prepare().await?; // creates the tables, if they are not there
//! let report = Job::new("clean-up", "2026-12-27").run(&store, job).await?;
//! println!("{report:?}");
//! # Ok(()) }
//! ```

mod connections;
mod errors;
mod statements;

use batchwright::store::{
    Cause, Claim, CommitError, Counts, Done, Ending, Fut, Opened, RunState, Save, Settled, StepId,
    Store, Take, Unfinished, VANISHED_LIMIT, host, limited,
};
use batchwright::{BoxError, Error, ErrorKind, Result};
use connections::{Connections, Lent};
use errors::{code, error, severity};
use serde_json::Value;
use sqlx::postgres::{PgPoolOptions, PgRow, PgSeverity};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Row};
use statements::{
    ANALYZE, BEAT, BEGIN, BEGIN_TO_WAIT, BEGUN, DONE, HAS, MANY, PROCESS, SAVE, UNDONE, UNFINISHED,
};
use std::error::Error as StdError;
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::{sleep, timeout};

/// The version of the tables this crate works with.
const VERSION: i32 = 1;

/// Compiles the example of the README.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeExamples;

/// The statements that make the tables, for databases that are changed by migrations only.
pub const SCHEMA: &str = include_str!("schema.sql");

/// Options for a pool that gets rid of connections that do not answer any more. They are for the functions
/// of a job that use the pool themselves, for example to read from it. The engine has connections of its
/// own, see [`Pg::new`].
///
/// If a server vanishes, for example in a failover, connections to it often do not end but go
/// silent. sqlx asks a connection for a sign of life when somebody takes it out of the pool, and gives up
/// after `acquire_timeout`, which is half a minute. With ten such connections in the pool that is longer
/// than a start tries to go on. It asks once more when the connection comes back, and waits for that
/// without an end, so that its place in the pool stays taken. With these options a connection has five
/// seconds to answer both times, and then a new one takes its place.
///
/// sqlx still asks a connection that has come back once more after that, without an end, so one that goes silent
/// just in between keeps its place until TCP gives up, which takes Linux a quarter of an hour. So let the pool
/// have more connections than the job needs. [`PgPool::close`] waits for such a one, too, so give it a time
/// limit.
///
/// A query waits just as long if the server vanishes before it has answered, and the engine cannot see that.
/// So give the queries that a function makes over the pool a time limit as well, and say with
/// [`passing`](batchwright::passing) that they are worth another try:
///
/// ```no_run
/// # use batchwright::{Pages, Result, pages, passing};
/// # use sqlx::PgPool;
/// use std::time::Duration;
/// use tokio::time::timeout;
///
/// # type Order = (i64, String);
/// # fn job(pool: PgPool) -> impl batchwright::Source<Item = Order> {
/// let page = move |after: Option<i64>| {
///     let pool = pool.clone();
///     async move {
///         let page = sqlx::query_as("select id, text from orders where id > $1 order by id limit 500")
///             .bind(after.unwrap_or(0))
///             .fetch_all(&pool);
///         Ok(timeout(Duration::from_secs(60), page).await.map_err(passing)??)
///     }
/// };
/// let orders = pages("id", page, |order: &Order| order.0);
/// # orders }
/// ```
///
/// Everything else is as in [`PgPoolOptions::new`]. A `before_acquire` or an `after_release` of your own takes
/// the place of these, so ask the connection there.
pub fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new()
        .test_before_acquire(false)
        .before_acquire(|connection, _| Box::pin(answers(connection)))
        .after_release(|connection, _| Box::pin(answers(connection)))
}

/// Whether the server gives a sign of life on this connection.
async fn answers(connection: &mut PgConnection) -> Result<bool, sqlx::Error> {
    match timeout(Duration::from_secs(5), connection.ping()).await {
        Ok(answer) => answer.map(|()| true),
        Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut).into()),
    }
}

/// Runs in PostgreSQL. The tables are found through the `search_path` of the connections.
#[derive(Debug, Clone)]
pub struct Pg {
    connections: Arc<Connections>,
    known: Arc<OnceCell<Known>>,
}

/// What has to be found out only once.
#[derive(Debug)]
struct Known {
    /// What the names of the tables begin with. It has the schema in it, because a function of the
    /// job may change the `search_path` for its transaction, and the last statement in it is ours.
    names: String,
    /// Whether the server can look now and then if its client is still there.
    watches: bool,
}

impl Known {
    fn sql(&self, statement: &str) -> AssertSqlSafe<String> {
        AssertSqlSafe(statement.replace("batchwright_", &self.names))
    }
}

/// A transaction of PostgreSQL. `&mut **tx` is the connection that sqlx wants.
///
/// Between two statements it can wait for no longer than the [`lease`](batchwright::Job::lease).
/// After that the server ends it, so that a process that was frozen holds nobody up. A function that
/// needs more time in between can set `idle_in_transaction_session_timeout` with `set local`.
///
/// The last statement in it is one of `batchwright` itself. A function that changes the role for its
/// transaction has to change it back.
#[derive(Debug)]
pub struct PgTx {
    connection: Lent,
    process: Process,
    /// No other transaction has the same.
    mark: String,
    lease: Duration,
}

/// How many transactions this process has begun for functions.
static TRANSACTIONS: AtomicU64 = AtomicU64::new(0);

impl PgTx {
    /// Sends something, and asks for the mark of an open transaction and whether the part still belongs to the owner.
    async fn ask(
        &mut self,
        known: &Known,
        first: &str,
        claim: &Claim,
    ) -> Result<(Option<String>, bool), sqlx::Error> {
        let sql = format!(
            "{first}; select current_setting('batchwright.tx', true),
                exists (select from batchwright_lease where owner = {} and owner <> 0)",
            claim.owner
        );
        let row = sqlx::raw_sql(known.sql(&sql));
        let row = row.fetch_one(&mut **self).await?;
        Ok((row.try_get(0)?, row.try_get(1)?))
    }

    /// Sends something, and asks for a setting. The session knows that by itself, so no lock on a table keeps the answer
    /// back.
    async fn setting(&mut self, first: &str, name: &str) -> Result<Option<String>, sqlx::Error> {
        let sql = format!("{first} select current_setting('batchwright.{name}', true)");
        let row = sqlx::raw_sql(AssertSqlSafe(sql));
        row.fetch_one(&mut **self).await?.try_get(0)
    }

    /// Whether the function has ended the transaction (R20).
    ///
    /// After a statement has failed PostgreSQL answers nothing more in a transaction, and that could be another one that
    /// the function has begun since. So this ends it, whatever it is. What a transaction has set for the whole session
    /// only stays if it was committed.
    async fn has_ended(&mut self) -> Result<bool, sqlx::Error> {
        match self.setting("", "tx").await {
            // The new one is there to be rolled back like any other.
            Err(sqlx::Error::Database(_)) => {
                let mark = self.setting("rollback; begin;", "mark").await?;
                Ok(mark.as_ref() == Some(&self.mark))
            }
            open => Ok(open?.as_deref() != Some("open")),
        }
    }

    /// Why the database can have refused something in the transaction, if there is more to it: the function has ended it
    /// before that, or the part has another owner by now (R21).
    async fn why(
        &mut self,
        known: &Known,
        claim: &Claim,
    ) -> Result<Option<CommitError>, sqlx::Error> {
        if self.has_ended().await? {
            return Ok(Some(CommitError::Ended));
        }
        let (_, owned) = self.ask(known, "rollback; begin", claim).await?;
        Ok((!owned).then_some(CommitError::NotOwner))
    }
}

/// The process of the server that works for a connection. Another one can have its number later, but hardly after
/// the same start of the server.
#[derive(Debug, Clone, Copy)]
struct Process {
    number: i32,
    server: i64,
}

impl Deref for PgTx {
    type Target = PgConnection;
    fn deref(&self) -> &PgConnection {
        &self.connection
    }
}

impl DerefMut for PgTx {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.connection
    }
}

impl Pg {
    /// Keeps the runs in the database of this pool.
    ///
    /// It takes no connection out of the pool, so a job can use it up. It opens connections of its own, with
    /// the options of the pool: one for each part that is worked on, but no more than the pool may have, one
    /// for the heartbeat, and one to ask whether a transaction is still there, once a function works in it for
    /// longer than a third of the lease. They stay open until the `Pg` and its clones are dropped. A
    /// `before_acquire` and an `after_release` are not called for them.
    ///
    /// [`pool_options`] makes a pool that also gets over connections that have gone silent.
    pub fn new(pool: PgPool) -> Self {
        Pg {
            connections: Arc::new(Connections::new(pool)),
            known: Arc::default(),
        }
    }

    /// Creates the tables, or brings them up to date. Does nothing if they are.
    pub async fn prepare(&self) -> Result<(), Error> {
        let prepared = async {
            let mut tx = self.begin_own(BEGIN).await?;
            let prepared = async {
                // Others may be doing the same right now.
                sqlx::query("select pg_advisory_xact_lock(hashtext('batchwright'))")
                    .execute(&mut *tx)
                    .await?;
                let there = "select to_regclass('batchwright_version') is not null";
                if sqlx::query_scalar(there).fetch_one(&mut *tx).await? {
                    names(&mut tx).await?;
                } else {
                    sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
                }
                Ok(())
            };
            let prepared = prepared.await;
            tx.end(prepared).await
        };
        let prepared = limited(prepared).await;
        prepared.map_err(|e| error("prepare the tables", e))
    }

    async fn lend(&self) -> Result<Lent, sqlx::Error> {
        Ok(self.connections.lend(None).await?.0)
    }

    /// The same, with a transaction for the engine itself.
    async fn begin_own(&self, begin: &str) -> Result<Lent, sqlx::Error> {
        Ok(self.connections.lend(Some(begin)).await?.0)
    }

    async fn known(&self, connection: &mut PgConnection) -> Result<&Known> {
        let find_out = async || {
            let names = names(&mut *connection).await?;
            // Not every version and not every system can do it.
            let set = "select set_config('client_connection_check_interval', '1000', true)";
            let watches = match sqlx::query(set).execute(&mut *connection).await {
                Ok(_) => true,
                Err(sqlx::Error::Database(_)) => false,
                Err(e) => return Err(e.into()),
            };
            Ok(Known { names, watches })
        };
        self.known.get_or_try_init(find_out).await
    }

    /// Whether this process is still there. A server that only reads cannot tell, because the transactions of the
    /// engine are on another one.
    async fn has(&self, process: Process) -> Result<bool, sqlx::Error> {
        let mut own = self.connections.own(&self.connections.questions).await?;
        let has = sqlx::query_scalar(HAS)
            .bind(process.server)
            .bind(process.number)
            .fetch_one(&mut *own)
            .await?;
        own.back();
        Ok(has)
    }

    async fn beat_on(
        &self,
        connection: &mut PgConnection,
        start: i64,
        owners: &[(i64, Duration)],
    ) -> Result<Vec<i64>> {
        let known = self.known(connection).await?;
        let (mut left, mut lost) = (owners.to_vec(), vec![]);
        // If another process has locked a lease, because it is just taking the part, that is over in
        // a moment. If it was the owner, whose last save is being committed, it can take long.
        for wait in [0, 5, 15, 30] {
            sleep(Duration::from_millis(wait)).await;
            let (ids, leases): (Vec<_>, Vec<_>) = left
                .iter()
                .map(|(owner, lease)| (*owner, lease.as_secs_f64()))
                .unzip();
            let query = sqlx::query_as(known.sql(BEAT))
                .bind(start)
                .bind(ids)
                .bind(leases);
            let rows: Vec<(i64, bool)> = query.fetch_all(&mut *connection).await?;
            left.retain(|(owner, _)| rows.contains(&(*owner, true)));
            lost.extend(rows.iter().filter(|row| !row.1).map(|row| row.0));
            if left.is_empty() {
                break;
            }
        }
        Ok(lost)
    }

    /// For the calls of an operator. Finds the highest round of the run and locks it, does something
    /// with its number and its state, and commits.
    async fn change_run(
        &self,
        what: &str,
        (job, key): (&str, &str),
        statements: impl FnOnce(&str) -> Result<&'static [&'static str]> + Send,
    ) -> Result<(), Error> {
        let changed = async {
            let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
            let changed = async {
                let known = self.known(&mut tx).await?;
                let sql = "select run, state from batchwright_run where job = $1 and key = $2
                    order by round desc limit 1 for no key update";
                let query = sqlx::query_as(known.sql(sql)).bind(job).bind(key);
                let found: Option<(i64, String)> = query.fetch_optional(&mut *tx).await?;
                let Some((run, state)) = found else {
                    return Err(misuse(format!("there is no run `{key}` of `{job}`")));
                };
                for sql in statements(&state)? {
                    let query = sqlx::query(known.sql(sql)).bind(run);
                    query.execute(&mut *tx).await?;
                }
                Ok(())
            };
            let changed = changed.await;
            tx.end(changed).await
        };
        limited(changed).await.map_err(|e| error(what, e))
    }
}

fn misuse(what: String) -> BoxError {
    Error::new(ErrorKind::Misuse, what).into()
}

/// The answer to `again` for a run that is open.
fn is_open((job, key): (&str, &str)) -> BoxError {
    misuse(format!(
        "the run `{key}` of `{job}` is open, and its next start goes on with it. To begin it anew all the same, give it \
         up with `abandon` first"
    ))
}

/// What the names of the tables begin with. Refuses tables that this version does not know (R6).
async fn names(connection: &mut PgConnection) -> Result<String> {
    let sql = "select version, (
        select quote_ident(n.nspname) from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = v.tableoid
    ) from batchwright_version v";
    let found: Result<(i32, String), _> = sqlx::query_as(sql).fetch_one(connection).await;
    let what = match found {
        Ok((VERSION, schema)) => return Ok(format!("{schema}.batchwright_")),
        Ok((found, _)) => format!(
            "the tables of batchwright have version {found}, and this program works with {VERSION}"
        ),
        Err(e) if code(&e).as_deref() == Some("42P01") => {
            "there are no tables of batchwright. `Pg::prepare` creates them".into()
        }
        Err(e) => return Err(e.into()),
    };
    Err(Error::new(ErrorKind::Tables, what).into())
}

/// The names of the steps that are not done, of those from `within` on, and those of `begun` that are
/// not there.
async fn undone(
    connection: &mut PgConnection,
    known: &Known,
    run: i64,
    within: &str,
    begun: &[String],
) -> Result<Vec<String>, sqlx::Error> {
    let query = sqlx::query_scalar(known.sql(UNDONE)).bind(run);
    let query = query.bind(within).bind(end_of(within)).bind(begun);
    query.fetch_all(connection).await
}

/// The first text after all those that begin with `within`, which ends with a space.
fn end_of(within: &str) -> String {
    match within.strip_suffix(' ') {
        Some(start) => format!("{start}!"),
        None => String::new(),
    }
}

fn text(value: &Value) -> String {
    value.to_string()
}

fn json(text: Option<String>) -> Result<Option<Value>> {
    Ok(text.map(|text| serde_json::from_str(&text)).transpose()?)
}

/// The answer to [`DONE`].
fn done(row: &PgRow) -> Result<Done> {
    Ok(Done {
        output: json(row.try_get(0)?)?.unwrap_or_default(),
        counts: counts(row, 1)?,
    })
}

fn counts(row: &PgRow, first: usize) -> Result<Counts> {
    let mut counts = Counts::default();
    let all = [
        &mut counts.read,
        &mut counts.written,
        &mut counts.rejected,
        &mut counts.in_doubt,
    ];
    for (i, count) in all.into_iter().enumerate() {
        *count = u64::try_from(row.try_get::<i64, _>(first + i)?)?;
    }
    Ok(counts)
}

/// The calls on a connection, without giving it back.
impl Pg {
    async fn open_on(
        &self,
        connection: &mut PgConnection,
        (job, key): (&str, &str),
        params: &Value,
        start: i64,
    ) -> Result<Opened> {
        // Asked for every time, because another program can bring the tables up to date.
        names(connection).await?;
        let known = self.known(connection).await?;
        let (run, state, params, value) = loop {
            for sql in [
                "insert into batchwright_run (job, key, params) select $1, $2, $3::json
                    where not exists (select from batchwright_run where job = $1 and key = $2) on conflict do nothing",
                // `again` leaves the parameters to the next start.
                "update batchwright_run set params = $3::json where job = $1 and key = $2 and params is null",
            ] {
                let query = sqlx::query(known.sql(sql))
                    .bind(job)
                    .bind(key)
                    .bind(text(params));
                query.execute(&mut *connection).await?;
            }
            let sql = "select run, state, params::text, value::text from batchwright_run where job = $1 and key = $2
                order by round desc limit 1";
            let query = sqlx::query_as(known.sql(sql)).bind(job).bind(key);
            let found: (i64, String, Option<String>, Option<String>) =
                query.fetch_one(&mut *connection).await?;
            // Somebody can have begun the run anew since the update.
            if let (run, state, Some(params), value) = found {
                break (run, state, params, value);
            }
        };
        let state = match state.as_str() {
            "completed" => RunState::Completed(json(value)?.unwrap_or_default()),
            "abandoned" => RunState::Abandoned,
            _ => {
                let sql = "insert into batchwright_start (start, run, host) values ($1, $2, $3) on conflict do nothing";
                let query = sqlx::query(known.sql(sql))
                    .bind(start)
                    .bind(run)
                    .bind(host());
                query.execute(&mut *connection).await?;
                RunState::Open
            }
        };
        Ok(Opened {
            run,
            state,
            params: serde_json::from_str(&params)?,
        })
    }

    /// In a transaction.
    async fn finish_in(
        &self,
        tx: &mut PgConnection,
        run: i64,
        start: i64,
        ending: &Ending,
        begun: &[String],
    ) -> Result<Vec<String>> {
        let known = self.known(tx).await?;
        // From here on nobody can split a step, so what is done stays all there is.
        let sql = "select r.state from batchwright_run r join batchwright_start b using (run)
            where r.run = $1 and b.start = $2 for no key update of r";
        let query = sqlx::query_scalar(known.sql(sql)).bind(run).bind(start);
        let state: Option<String> = query.fetch_optional(&mut *tx).await?;
        let (ending, failure) = match (ending, state.as_deref()) {
            (Ending::Completed(_), None) => {
                let what = "the database does not know this start any more, so it has lost its last commits, probably in a \
                            failover";
                return Err(Error::new(ErrorKind::Database, what).into());
            }
            (_, None) => return Ok(vec![]),
            (Ending::Completed(_), Some("abandoned")) => {
                return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
            }
            (Ending::Completed(value), Some(state)) => {
                if state == "open" {
                    let undone = undone(tx, known, run, "", begun).await?;
                    if !undone.is_empty() {
                        return Ok(undone);
                    }
                    let sql = "update batchwright_run set state = 'completed', value = $2::json,
                        ended_at = clock_timestamp() where run = $1";
                    let query = sqlx::query(known.sql(sql)).bind(run).bind(text(value));
                    query.execute(&mut *tx).await?;
                }
                ("completed", None)
            }
            (Ending::Stopped(why), _) => ("stopped", why.as_ref()),
            (Ending::Failed(failure), _) => ("failed", Some(failure)),
        };
        let free =
            "update batchwright_lease set owner = 0 where run = $1 and start = $2 and owner <> 0";
        let query = sqlx::query(known.sql(free)).bind(run).bind(start);
        query.execute(&mut *tx).await?;
        let ended = "update batchwright_start set ended_at = clock_timestamp(), ending = $2, failure = $3 where start = $1";
        let query = sqlx::query(known.sql(ended))
            .bind(start)
            .bind(ending)
            .bind(failure);
        query.execute(&mut *tx).await?;
        Ok(vec![])
    }

    async fn split_on(
        &self,
        connection: &mut PgConnection,
        at: &StepId,
        start: i64,
        inputs: &[Value],
        around: Option<&Claim>,
        seen: &[String],
    ) -> Result<Vec<String>> {
        let known = self.known(connection).await?;
        let query = sqlx::query_as(known.sql(&statements::split()))
            .bind(at.run)
            .bind(&*at.step)
            .bind(start)
            .bind(inputs.iter().map(text).collect::<Vec<_>>())
            .bind(seen)
            .bind(around.map_or(0, |claim| claim.owner));
        let (lost, split): (Option<Vec<String>>, bool) = query.fetch_one(&mut *connection).await?;
        if split && inputs.len() > MANY {
            // It is only slower without. The role may not be allowed to do it.
            let _ = sqlx::query(known.sql(ANALYZE)).execute(connection).await;
        }
        Ok(lost.unwrap_or_default())
    }

    async fn take_on(
        &self,
        connection: &mut PgConnection,
        at: &StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        (except, seen): (&[i32], &[String]),
    ) -> Result<Take> {
        let (run, step) = (at.run, &*at.step);
        let known = self.known(connection).await?;
        let taken = loop {
            let query = sqlx::query(known.sql(&statements::take()))
                .bind(run)
                .bind(step)
                .bind(start)
                .bind(owner)
                .bind(lease.as_secs_f64())
                .bind(except)
                .bind(VANISHED_LIMIT)
                .bind(seen);
            match query.fetch_optional(&mut *connection).await {
                // An earlier call with this number, whose answer was lost, has only now come to its
                // end. The next try finds the part it took.
                Err(e) if code(&e).as_deref() == Some("23505") => {}
                taken => break taken?,
            }
        };
        if let Some(row) = taken {
            let mut claim = Claim::new(at.clone(), row.try_get(0)?, owner);
            claim.seq = row.try_get(1)?;
            claim.input = serde_json::from_str(row.try_get(2)?)?;
            claim.source = json(row.try_get(3)?)?;
            claim.position = json(row.try_get(4)?)?;
            claim.sending = json(row.try_get(5)?)?;
            claim.counts = counts(&row, 6)?;
            claim.again = row.try_get(10)?;
            claim.lease = lease * 2_u32.pow(row.try_get::<i32, _>(11)?.try_into()?);
            claim.saves = row.try_get(12)?;
            claim.parts = row.try_get(13)?;
            return Ok(Take::Part(claim));
        }
        let query = sqlx::query_as(known.sql(&statements::left()))
            .bind(run)
            .bind(step)
            .bind(except)
            .bind(0_i64)
            .bind(VANISHED_LIMIT)
            .bind(start);
        let left: Option<(bool, bool, i64, i64, Vec<i32>)> =
            query.fetch_optional(&mut *connection).await?;
        Ok(match left {
            Some((_, true, 0, ..)) => {
                let query = sqlx::query(known.sql(DONE)).bind(run).bind(step);
                Take::Done(done(&query.fetch_one(connection).await?)?)
            }
            None | Some((false, ..)) => Take::Closed,
            Some((_, false, ..)) => Take::NotSplit,
            Some((.., others, _)) if others > 0 => {
                // One of them could have been taken, unless a step before this one got lost.
                let query = sqlx::query_scalar(known.sql(&statements::lost("$2")));
                let query = query.bind(run).bind(seen);
                match query.fetch_all(connection).await? {
                    lost if lost.is_empty() => Take::Wait,
                    lost => Take::Undone(lost),
                }
            }
            Some((.., given_up)) => Take::Left(given_up),
        })
    }

    /// Puts the save into the transaction.
    async fn save_in(&self, tx: &mut PgTx, claim: &Claim, save: &Save) -> Result<(), CommitError> {
        let refused = |e: sqlx::Error| CommitError::Refused(e.into());
        let known = self.known(tx).await.map_err(CommitError::Refused)?;
        let count = |n: u64| i64::try_from(n).map_err(|e| CommitError::Refused(e.into()));
        let (positions, (kinds, reasons)): (Vec<_>, (Vec<_>, Vec<_>)) = save
            .rejects
            .iter()
            .map(|r| (text(&r.position), (r.kind, &*r.reason)))
            .unzip();
        let query = sqlx::query_as(known.sql(SAVE))
            .bind(claim.at.run)
            .bind(&*claim.at.step)
            .bind(claim.part)
            .bind(claim.owner)
            .bind(save.seq)
            .bind(save.position.as_ref().map(text))
            .bind(save.source.as_ref().map(text))
            .bind(save.sending.as_ref().map(text))
            .bind(count(save.counts.read)?)
            .bind(count(save.counts.written)?)
            .bind(count(save.counts.rejected)?)
            .bind(count(save.counts.in_doubt)?)
            .bind(save.output.as_ref().map(text))
            .bind(save.done)
            .bind(positions)
            .bind(kinds)
            .bind(reasons);
        match query.fetch_one(&mut **tx).await.map_err(refused)? {
            (true, _) => {}
            (_, true) => return Err(CommitError::NotOwner),
            (_, false) => return Err(CommitError::Ended),
        }
        // After the save, because from there on nobody can split a step inside of this part.
        if let Some(inside) = &save.inside {
            let undone = undone(tx, known, claim.at.run, &inside.within, &inside.begun).await;
            let undone = undone.map_err(refused)?;
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        Ok(())
    }

    /// In a transaction that waits.
    async fn settle_in(&self, tx: &mut PgConnection, claim: &Claim, seq: i64) -> Result<Settled> {
        let known = self.known(tx).await?;
        // The lock is there as long as the lost transaction is.
        let sql = "select owner, seq from batchwright_part where run = $1 and step = $2 and part = $3 for update";
        let query = sqlx::query_as(known.sql(sql))
            .bind(claim.at.run)
            .bind(&*claim.at.step)
            .bind(claim.part);
        let found: Option<(i64, i64)> = query.fetch_optional(tx).await?;
        Ok(match found {
            Some((owner, saved)) if owner == claim.owner => match saved >= seq {
                true => Settled::Saved,
                false => Settled::NotSaved,
            },
            _ => Settled::NotOwner,
        })
    }
}

impl Store for Pg {
    type Tx = PgTx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
    ) -> Fut<'a, Result<Opened>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let opened = self.open_on(&mut connection, (job, key), params, start);
            let opened = opened.await;
            connection.back();
            opened
        })
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let mut tx = self.begin_own(BEGIN).await?;
            let undone = self.finish_in(&mut tx, run, start, ending, begun);
            let undone = undone.await;
            tx.end(undone).await
        })
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let unfinished = async {
                let known = self.known(&mut connection).await?;
                let query = sqlx::query_as(known.sql(UNFINISHED));
                let query = query.bind(run).bind(within).bind(end_of(within));
                let query = query.bind(begun);
                let rows: Vec<(String, bool)> = query.fetch_all(&mut *connection).await?;
                let rows = rows.into_iter();
                Ok(rows
                    .map(|(step, owned)| Unfinished { step, owned })
                    .collect())
            };
            let unfinished = unfinished.await;
            connection.back();
            unfinished
        })
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let begun = async {
                let known = self.known(&mut connection).await?;
                let query = sqlx::query_scalar(known.sql(BEGUN));
                let query = query.bind(run).bind(within).bind(end_of(within));
                Ok(query.fetch_all(&mut *connection).await?)
            };
            let begun = begun.await;
            connection.back();
            begun
        })
    }

    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let lost = self.split_on(&mut connection, at, start, inputs, around, seen);
            let lost = lost.await;
            connection.back();
            lost
        })
    }

    fn take<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        except: &'a [i32],
        seen: &'a [String],
    ) -> Fut<'a, Result<Take>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let taken = self.take_on(&mut connection, at, start, owner, lease, (except, seen));
            let taken = taken.await;
            connection.back();
            taken
        })
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let done = async {
                let known = self.known(&mut connection).await?;
                let query = sqlx::query(known.sql(&statements::done_only()));
                let query = query.bind(at.run).bind(&*at.step);
                let row = query.fetch_optional(&mut *connection).await?;
                row.as_ref().map(done).transpose()
            };
            let done = done.await;
            connection.back();
            done
        })
    }

    fn beat<'a>(&'a self, start: i64, owners: &'a [(i64, Duration)]) -> Fut<'a, Result<Vec<i64>>> {
        Box::pin(async move {
            let mut own = self.connections.own(&self.connections.beats).await?;
            let lost = self.beat_on(&mut own, start, owners).await?;
            own.back();
            Ok(lost)
        })
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            let mut connection = self.lend().await?;
            let released = async {
                let known = self.known(&mut connection).await?;
                // The second condition is there for the index.
                let sql = "update batchwright_lease set owner = 0 where owner = $1 and owner <> 0";
                let query = sqlx::query(known.sql(sql)).bind(owner);
                query.execute(&mut *connection).await?;
                Ok(())
            };
            let released = released.await;
            connection.back();
            released
        })
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<PgTx>> {
        Box::pin(async move {
            // If this process is frozen or killed in the transaction, the database ends it, so that
            // its locks are gone when the part has the next owner.
            let limit = claim.lease.as_millis().min(i32::MAX as u128);
            let mark = format!("{}/{}", claim.owner, TRANSACTIONS.fetch_add(1, Relaxed));
            let mut sql = format!(
                "{PROCESS}; begin; set local batchwright.tx = 'open'; set batchwright.mark = '{mark}';
                set local idle_in_transaction_session_timeout = {limit}"
            );
            if self.known.get().is_some_and(|known| known.watches) {
                sql += &format!("; set local client_connection_check_interval = {limit}");
            }
            let (connection, row) = self.connections.lend(Some(&sql)).await?;
            let row = row.ok_or(sqlx::Error::RowNotFound)?;
            Ok(PgTx {
                connection,
                process: Process {
                    number: row.try_get(0)?,
                    server: row.try_get(1)?,
                },
                mark,
                lease: claim.lease,
            })
        })
    }

    fn gone<'a>(&'a self, tx: &PgTx) -> Fut<'a, BoxError> {
        let (process, pause) = (tx.process, tx.lease / 3);
        Box::pin(async move {
            loop {
                sleep(pause).await;
                if let Ok(Ok(false)) = timeout(pause, self.has(process)).await {
                    let what = "the server has ended the transaction, or another server has taken its place. A function can \
                                wait for no longer than the `lease` between two statements";
                    return what.into();
                }
            }
        })
    }

    fn check<'a>(&'a self, tx: &'a mut PgTx, claim: &'a Claim) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let known = self.known(&mut *tx).await.map_err(CommitError::Unknown)?;
            let all = "set constraints all immediate";
            let refused = match tx.ask(known, all, claim).await {
                Ok((open, _)) if open.as_deref() != Some("open") => return Err(CommitError::Ended),
                Ok((_, true)) => return Ok(()),
                Ok((_, false)) => return Err(CommitError::NotOwner),
                Err(e) => e,
            };
            Err(match tx.why(known, claim).await {
                Ok(Some(why)) => why,
                Ok(None) => CommitError::Refused(refused.into()),
                Err(e) => CommitError::Unknown(e.into()),
            })
        })
    }

    fn commit<'a>(
        &'a self,
        mut tx: PgTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            if let Err(mut e) = self.save_in(&mut tx, claim, save).await {
                if matches!(e, CommitError::Refused(_))
                    && let Some(known) = self.known.get()
                    && let Ok(Some(why)) = tx.why(known, claim).await
                {
                    e = why;
                }
                // What the function has done must not get lost because the step is cut off while this waits (R20).
                // The connection is closed instead.
                if !matches!(e, CommitError::Ended) {
                    self.rollback(tx).await;
                }
                return Err(e);
            }
            let committed = tx.connection.commit().await;
            match committed.as_ref().map_err(severity) {
                // The transaction has ended, also with an error.
                Ok(()) | Err(Some(PgSeverity::Error)) => {
                    tx.connection.back();
                    committed.map_err(|e| CommitError::Refused(e.into()))
                }
                // Anything worse only ends the connection, and the server may have committed before that.
                Err(_) => committed.map_err(|e| CommitError::Unknown(e.into())),
            }
        })
    }

    fn rollback<'a>(&'a self, tx: PgTx) -> Fut<'a, ()> {
        Box::pin(tx.connection.rollback())
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(async move {
            let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
            let settled = self.settle_in(&mut tx, claim, seq).await;
            tx.end(settled).await
        })
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Cause {
        errors::cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        errors::words(error)
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(self.change_run("give up the run", (job, key), move |state| {
            if state == "completed" {
                return Err(misuse(format!("the run `{key}` of `{job}` is completed")));
            }
            Ok(&[
                "update batchwright_run set state = 'abandoned', ended_at = clock_timestamp() where run = $1 and state = 'open'",
                // Waits for the chunks that are being committed. After this the owners cannot save.
                "update batchwright_part set owner = 0 where run = $1 and not done",
                "update batchwright_lease set owner = 0 where run = $1",
            ])
        }))
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let begun = self.change_run("begin the run anew", (job, key), move |state| {
                if state == "open" {
                    return Err(is_open((job, key)));
                }
                Ok(&["insert into batchwright_run (job, key, round) select job, key, round + 1 from batchwright_run where run = $1"])
            });
            begun.await.map_err(|e| {
                let cause = e.source().and_then(|e| e.downcast_ref());
                match cause.and_then(code).as_deref() {
                    // Somebody else has done it at the same moment.
                    Some("23505") => error("begin the run anew", is_open((job, key))),
                    _ => e,
                }
            })
        })
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(self.change_run("unblock the run", (job, key), |_| {
            Ok(&["update batchwright_lease set owner = 0, vanished = 0
                where run = $1 and (owner = 0 or until < clock_timestamp())"])
        }))
    }
}
