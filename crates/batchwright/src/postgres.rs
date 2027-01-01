//! Keeps the runs of jobs in PostgreSQL, through sqlx. Needs the feature `postgres`.
//!
//! ```no_run
//! use batchwright::{Cx, Job, Result};
//! use batchwright::postgres::{Pg, PgTx};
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
//! let store = Pg::connect("postgres://localhost/shop").await?;
//! store.prepare().await?; // creates the tables, if they are not there
//! let report = Job::new("clean-up", "2026-12-27").run(&store, job).await?;
//! println!("{report:?}");
//! # Ok(()) }
//! ```

mod connections;
mod errors;
mod statements;

use crate::shared::NoAnswer;
use crate::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Fut, HUNDRED_YEARS, Opened, Other,
    Reject, RejectInfo, Room, RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId,
    StepInfo, Store, TAKEN_OUT, Take, Unfinished, VANISHED_LIMIT, host, left_in_doubt, limited,
};
use crate::{BoxError, Error, ErrorKind, Result};
use connections::{CONNECT, Connections, Lent, Process};
pub(crate) use errors::cause;
use errors::{code, error, of_the_engine, severity};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow, PgSeverity};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Row};
use statements::{
    ALONE, AT_WORK, BEAT, BEGIN, BEGIN_TO_WAIT, BEGUN, DELETE, DONE, DOUBT, FAIL, FORGET, HAS,
    MANY, NAMES, PLAN_ANEW, SAVE, START, WORKS, is_alive,
};
use std::collections::HashSet;
use std::error::Error as StdError;
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::OnceCell;
use tokio::time::{sleep, timeout};

/// The version of the tables this crate works with.
const VERSION: i32 = 2;

/// The statements that make the tables, for databases that are changed by migrations only.
pub const SCHEMA: &str = include_str!("postgres/schema.sql");

/// The statements that bring older tables up to date, one text for each version: the first one is for tables of version 1.
/// [`Pg::prepare`] runs those that are missing. They are here for databases that are changed by migrations only.
pub const UPGRADES: &[&str] = &[include_str!("postgres/upgrade-2.sql")];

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
/// [`passing`](crate::passing) that they are worth another try:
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
    large: Large,
}

/// The steps with many parts that this process has come to.
///
/// The server keeps the plan of a statement. One that was made while the tables were tiny reads all of them, which costs nothing then.
/// It costs a lot once such a step is there, and the server notices that by itself only when it has looked at the tables once more,
/// which can take a minute. So with each of these steps every statement is another one, and gets a new plan.
#[derive(Debug, Default)]
struct Large {
    steps: Mutex<HashSet<StepId>>,
    count: AtomicU64,
}

impl Large {
    fn is_there(&self, at: &StepId, parts: usize) {
        if parts <= MANY {
            return;
        }
        let mut steps = self.steps.lock().unwrap_or_else(PoisonError::into_inner);
        // Nobody needs to remember all of them for ever. One that comes again only costs new plans.
        if steps.len() == 100 {
            steps.clear();
        }
        if steps.insert(at.clone()) {
            self.count.fetch_add(1, Relaxed);
        }
    }
}

impl Known {
    fn sql(&self, statement: &str) -> AssertSqlSafe<String> {
        let sql = statement.replace("batchwright_", &self.names);
        AssertSqlSafe(match self.large.count.load(Relaxed) {
            0 => sql,
            large => format!("{sql}\n-- {large}"),
        })
    }
}

/// A transaction of PostgreSQL. `&mut **tx` is the connection that sqlx wants.
///
/// Between two statements it can wait for no longer than the [`lease`](crate::Job::lease).
/// After that the server ends it, so that a process that was frozen holds nobody up. A function that
/// needs more time in between can set `idle_in_transaction_session_timeout` with `set local`.
///
/// The last statement in it is one of `batchwright` itself. A function that changes the role for its
/// transaction has to change it back.
///
/// Another function gets the same connection later. So what a function sets, it sets with `set local`. The usual settings are
/// looked at: if one of them was changed for the whole session, such as the `search_path` by a script of `pg_dump`, the
/// connection is not used again. A temporary table needs `on commit drop`, and a lock `pg_advisory_xact_lock`, because
/// what belongs to the session stays there.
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

/// What a transaction of a function says about itself.
struct Asked {
    /// Whether it is still the one that the engine has begun.
    is_open: bool,
    /// Whether the part belongs to the same owner, as far as the transaction can see.
    is_owned: bool,
    /// Whether it sees what others do meanwhile. If the function has chosen a higher isolation level, it sees everything as it was
    /// when it began.
    is_now: bool,
}

impl PgTx {
    /// Sends something, and asks what there is to know about the transaction.
    async fn ask(
        &mut self,
        known: &Known,
        first: &str,
        claim: &Claim,
    ) -> Result<Asked, sqlx::Error> {
        let sql = format!(
            "{first}; select current_setting('batchwright.tx', true),
                exists (select from batchwright_lease where owner = {} and owner <> 0),
                current_setting('transaction_isolation') in ('read committed', 'read uncommitted')",
            claim.owner
        );
        let row = sqlx::raw_sql(known.sql(&sql));
        let row = row.fetch_one(&mut **self).await?;
        let open: Option<String> = row.try_get(0)?;
        Ok(Asked {
            is_open: open.as_deref() == Some("open"),
            is_owned: row.try_get(1)?,
            is_now: row.try_get(2)?,
        })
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

    /// What there is to say about a transaction that will be undone, whatever the database has said to it: the function has
    /// ended it, or the part has another owner by now (R21). There is another one after this.
    async fn why(
        &mut self,
        known: &Known,
        claim: &Claim,
    ) -> Result<Option<CommitError>, sqlx::Error> {
        if self.has_ended().await? {
            return Ok(Some(CommitError::Ended));
        }
        let asked = self.ask(known, "rollback; begin", claim).await?;
        Ok((!asked.is_owned).then_some(CommitError::NotOwner))
    }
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
    /// Keeps the runs in the database with this address, such as `postgres://user:password@host/name`.
    ///
    /// The functions of a job can use the [`pool`](Self::pool), which has the [`pool_options`]. The engine has connections of
    /// its own, see [`new`](Self::new).
    ///
    /// Fails at once if the server refuses the connection.
    pub async fn connect(address: &str) -> Result<Self, Error> {
        let connected = async {
            let options: PgConnectOptions = address.parse()?;
            // A pool would try again for half a minute, and not say what is wrong after that.
            let connection = timeout(CONNECT, PgConnection::connect_with(&options)).await;
            let connection = connection.map_err(|_| NoAnswer(CONNECT))??;
            let _ = connection.close().await;
            Ok(Self::new(pool_options().connect_lazy_with(options)))
        };
        connected
            .await
            .map_err(|e| error("connect to the database", e))
    }

    /// Keeps the runs in the database of this pool.
    ///
    /// It takes no connection out of the pool, so a job can use it up. **It opens connections of its own**, with
    /// the options of the pool: one for each transaction in which a function of the job works, but no more than
    /// [`max_transactions`](Self::max_transactions), and up to four more, for saving and taking parts, for the
    /// heartbeat, and to ask whether a transaction is still there. So with a pool of 10 connections a process can have
    /// 24 in all. They stay open until the `Pg` and its clones are dropped. A `before_acquire` and an `after_release`
    /// are not called for them.
    ///
    /// [`pool_options`] makes a pool that also gets over connections that have gone silent.
    pub fn new(pool: PgPool) -> Self {
        let most = pool.options().get_max_connections() as usize;
        Pg {
            connections: Arc::new(Connections::new(pool, most)),
            known: Arc::default(),
        }
    }

    /// In how many transactions the functions of a job can work at the same time in this process, 1 at least. As many as the
    /// pool may have connections unless set.
    ///
    /// If more parts than this work in transactions, the others wait for as long as it takes. They keep their parts meanwhile,
    /// which another process could work on. So let [`each`](crate::Parts::each) work on no more of them at once than that.
    ///
    /// Call it before the first use. The connections that were opened before are left to the clones made before.
    pub fn max_transactions(self, most: usize) -> Self {
        let pool = self.pool().clone();
        Pg {
            connections: Arc::new(Connections::new(pool, most)),
            known: self.known,
        }
    }

    /// The pool, for the functions of a job that read from the database themselves.
    pub fn pool(&self) -> &PgPool {
        self.connections.pool()
    }

    /// Creates the tables, or brings them up to date. Does nothing if they are.
    ///
    /// To change tables, this waits for the transactions that use them, and everybody else waits for this. If jobs of an
    /// older version are at work, it can fail because of that, and can be called again. From then on their next start is
    /// refused, so change the program first.
    pub async fn prepare(&self) -> Result<(), Error> {
        let prepared = async {
            let mut tx = self.begin_own(BEGIN).await?;
            let prepared = async {
                // Others may be doing the same right now.
                sqlx::query("select pg_advisory_xact_lock(hashtext('batchwright'))")
                    .execute(&mut *tx)
                    .await?;
                // A function of a job can have changed the `search_path` of this connection.
                let here = self.known.get().map_or(HERE, |known| &known.names);
                let there = sqlx::query_scalar("select to_regclass($1 || 'version') is not null");
                let statements = match there.bind(here).fetch_one(&mut *tx).await? {
                    true => missing(names(&mut tx, here).await?.0)?,
                    false => &[SCHEMA],
                };
                for sql in statements {
                    sqlx::raw_sql(*sql).execute(&mut *tx).await?;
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

    /// The same for a call that needs the names of the tables. It has to know them before, because nobody may wait for a
    /// connection who has one already.
    async fn lend_for_tables(&self) -> Result<(&Known, Lent)> {
        Ok((self.known().await?, self.lend().await?))
    }

    /// The same, with a transaction for the engine itself.
    async fn begin_own(&self, begin: &str) -> Result<Lent, sqlx::Error> {
        Ok(self.connections.lend(Some(begin)).await?.0)
    }

    async fn known(&self) -> Result<&Known> {
        if let Some(known) = self.known.get() {
            return Ok(known);
        }
        let mut connection = self.lend().await?;
        let known = self.known_on(&mut connection).await;
        connection.back();
        known
    }

    /// Asks on this connection, if nobody has done so before. It must not be in a transaction: the question about the setting
    /// would end that, because not every version has it.
    async fn known_on(&self, connection: &mut PgConnection) -> Result<&Known> {
        let find_out = async || {
            let (version, names) = names(&mut *connection, HERE).await?;
            is_up_to_date(version)?;
            // Not every version and not every system can do it.
            let set = "select set_config('client_connection_check_interval', '1000', true)";
            let watches = match sqlx::query(set).execute(&mut *connection).await {
                Ok(_) => true,
                Err(sqlx::Error::Database(_)) => false,
                Err(e) => return Err(e.into()),
            };
            let large = Large::default();
            Ok(Known {
                names,
                watches,
                large,
            })
        };
        let known = self.known.get_or_try_init(find_out).await;
        known.map_err(of_the_engine)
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
        known: &Known,
        connection: &mut PgConnection,
        (start, lease): (i64, Duration),
        owners: &[(i64, Duration)],
    ) -> Result<Beat> {
        let (mut left, mut beat) = (owners.to_vec(), Beat::default());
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
                .bind(leases)
                .bind(lease.as_secs_f64());
            let (stop, busy, lost): (bool, Vec<i64>, Vec<i64>) =
                query.fetch_one(&mut *connection).await?;
            left.retain(|(owner, _)| busy.contains(owner));
            beat.stop = stop;
            beat.lost.extend(lost);
            if left.is_empty() {
                break;
            }
        }
        Ok(beat)
    }

    /// For the calls of an operator. Finds the highest round of the run and locks it, does something
    /// with its number and its state, and commits. Returns how many rows the last statement has changed.
    async fn change_run(
        &self,
        what: &str,
        (job, key): (&str, &str),
        statements: impl FnOnce(&str) -> Result<&'static [&'static str]> + Send,
    ) -> Result<u64, Error> {
        let changed = async {
            let known = self.known().await?;
            let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
            let changed = async {
                let (run, state) = Self::lock_run(known, &mut tx, (job, key)).await?;
                let mut changed = 0;
                for sql in statements(&state)? {
                    let query = sqlx::query(known.sql(sql)).bind(run);
                    changed = query.execute(&mut *tx).await?.rows_affected();
                }
                Ok(changed)
            };
            let changed = changed.await;
            tx.end(changed).await
        };
        limited(changed).await.map_err(|e| error(what, e))
    }

    /// The highest round of a run and its state. Nobody can take or split anything in it until the end of this transaction.
    async fn lock_run(
        known: &Known,
        tx: &mut PgConnection,
        (job, key): (&str, &str),
    ) -> Result<(i64, String)> {
        let sql = "select run, state from batchwright_run where job = $1 and key = $2
            order by round desc limit 1 for no key update";
        let query = sqlx::query_as(known.sql(sql)).bind(job).bind(key);
        let found: Option<(i64, String)> = query.fetch_optional(tx).await?;
        found.ok_or_else(|| misuse(format!("there is no run `{key}` of `{job}`")))
    }

    /// For an operator who needs no lock on a run. Lets `read` have a connection.
    async fn look<T>(
        &self,
        what: &str,
        read: impl AsyncFnOnce(&Known, &mut PgConnection) -> Result<T>,
    ) -> Result<T, Error> {
        let looked = async {
            let (known, mut connection) = self.lend_for_tables().await?;
            let read = read(known, &mut connection).await;
            connection.back();
            read
        };
        limited(looked).await.map_err(|e| error(what, e))
    }
}

fn misuse(what: String) -> BoxError {
    Error::new(ErrorKind::Misuse, what).into()
}

fn is_not_open((job, key): (&str, &str)) -> BoxError {
    misuse(format!("the run `{key}` of `{job}` is not open"))
}

/// The answer to `again` for a run that is open.
fn is_open((job, key): (&str, &str)) -> BoxError {
    misuse(format!(
        "the run `{key}` of `{job}` is open, and its next start goes on with it. To begin it anew all the same, give it \
         up with `abandon` first"
    ))
}

/// What the names of the tables begin with where the `search_path` finds them.
const HERE: &str = "batchwright_";

/// The version of the tables whose names begin like this, and what these begin with in any case.
async fn names(connection: &mut PgConnection, here: &str) -> Result<(i32, String)> {
    let sql = AssertSqlSafe(format!(
        "select version, (
            select quote_ident(n.nspname) from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = v.tableoid
        ) from {here}version v"
    ));
    let found: Result<(i32, String), _> = sqlx::query_as(sql).fetch_one(connection).await;
    match found {
        Ok((version, schema)) => Ok((version, format!("{schema}.batchwright_"))),
        Err(e) if code(&e).as_deref() == Some("42P01") => Err(no_tables()),
        Err(e) => Err(e.into()),
    }
}

fn no_tables() -> BoxError {
    let what = "there are no tables of batchwright. `Pg::prepare` creates them";
    Error::new(ErrorKind::Tables, what).into()
}

/// Refuses tables of another version (R6).
fn is_up_to_date(version: i32) -> Result<()> {
    let what = match version {
        VERSION => return Ok(()),
        older if older < VERSION => "`Pg::prepare` brings them up to date",
        _ => "It is too old for them",
    };
    let what = format!(
        "the tables of batchwright have version {version}, and this program works with {VERSION}. {what}"
    );
    Err(Error::new(ErrorKind::Tables, what).into())
}

/// What has to be done to tables of this version. The first upgrade is for those of version 1.
fn missing(version: i32) -> Result<&'static [&'static str]> {
    match version.checked_sub(1).map(usize::try_from) {
        Some(Ok(done)) if done <= UPGRADES.len() => Ok(&UPGRADES[done..]),
        _ => is_up_to_date(version).map(|()| &[][..]),
    }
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
    let query = sqlx::query_scalar(known.sql(&statements::undone())).bind(run);
    let query = query.bind(within).bind(end_of(within)).bind(begun);
    query.fetch_all(connection).await
}

/// Lets nobody save anything for this step or inside of it any more until the transaction ends.
async fn hold(
    connection: &mut PgConnection,
    known: &Known,
    run: i64,
    step: &str,
) -> Result<(), sqlx::Error> {
    let query = sqlx::query(known.sql(&statements::hold()));
    query.bind(run).bind(step).execute(connection).await?;
    Ok(())
}

/// Whether a step is there, whether it is done, and whether somebody works on it or inside of it.
async fn state_of_step(
    connection: &mut PgConnection,
    known: &Known,
    run: i64,
    step: &str,
) -> Result<(bool, bool, bool), sqlx::Error> {
    let query = sqlx::query_as(known.sql(&statements::state_of_step()));
    query.bind(run).bind(step).fetch_one(connection).await
}

/// Ends a step that is not done without a result, with what is inside of it. Nobody saves anything for it, see [`hold`].
async fn end_step(
    connection: &mut PgConnection,
    known: &Known,
    run: i64,
    step: &str,
    failure: &str,
) -> Result<()> {
    let query = sqlx::query(known.sql(&statements::fail_all()));
    let query = query.bind(run).bind(step).bind(failure);
    query.execute(&mut *connection).await?;
    let query = sqlx::query_as(known.sql(&statements::notes())).bind(run);
    let notes: Vec<(String, i32, String)> = query.bind(step).fetch_all(&mut *connection).await?;
    let (mut steps, mut parts, mut rejects) = (vec![], vec![], vec![]);
    for (step, part, note) in notes {
        for reject in left_in_doubt(&serde_json::from_str(&note)?) {
            steps.push(step.clone());
            parts.push(part);
            rejects.push(reject);
        }
    }
    if !rejects.is_empty() {
        let (positions, (kinds, reasons)) = columns(&rejects);
        let query = sqlx::query(known.sql(DOUBT)).bind(run);
        let query = query.bind(steps).bind(parts).bind(positions);
        let query = query.bind(kinds).bind(reasons);
        query.execute(&mut *connection).await?;
    }
    for sql in statements::close() {
        let query = sqlx::query(known.sql(&sql)).bind(run).bind(step);
        query.execute(&mut *connection).await?;
    }
    Ok(())
}

/// The positions of items that were set aside, and what kind they are of and why.
fn columns(rejects: &[Reject]) -> (Vec<String>, (Vec<&'static str>, Vec<&str>)) {
    let each = rejects.iter();
    each.map(|r| (text(&r.position), (r.kind, &*r.reason)))
        .unzip()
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
        failure: row.try_get(5)?,
        renamed_to: row.try_get(6)?,
    })
}

/// A time that the database has given in microseconds.
fn time(row: &PgRow, column: usize) -> Result<Option<SystemTime>> {
    let time = |micros: i64| {
        let distance = Duration::from_micros(micros.unsigned_abs());
        match micros < 0 {
            true => SystemTime::UNIX_EPOCH.checked_sub(distance),
            false => SystemTime::UNIX_EPOCH.checked_add(distance),
        }
    };
    let micros: Option<i64> = row.try_get(column)?;
    let time = micros
        .map(|micros| time(micros).ok_or("the database has a time that this system does not know"));
    Ok(time.transpose()?)
}

/// The same for one that is always there.
fn time_of(row: &PgRow, column: usize) -> Result<SystemTime> {
    Ok(time(row, column)?.unwrap_or(SystemTime::UNIX_EPOCH))
}

/// An answer to [`statements::runs`].
fn run_info(row: &PgRow) -> Result<RunInfo> {
    let mut info = RunInfo {
        run: row.try_get(0)?,
        job: row.try_get(1)?,
        key: row.try_get(2)?,
        round: row.try_get(3)?,
        state: row.try_get(4)?,
        params: json(row.try_get(5)?)?,
        value: json(row.try_get(6)?)?,
        created_at: time_of(row, 7)?,
        ended_at: time(row, 8)?,
        ..RunInfo::default()
    };
    if let Some(host) = row.try_get(9)? {
        info.last_start = Some(StartInfo {
            host,
            began_at: time_of(row, 10)?,
            seen_at: time_of(row, 11)?,
            ended_at: time(row, 12)?,
            is_alive: row.try_get(13)?,
            ending: row.try_get(14)?,
            failure: row.try_get(15)?,
            ..StartInfo::default()
        });
    }
    Ok(info)
}

/// An answer to [`statements::steps`].
fn step_info(row: &PgRow) -> Result<StepInfo> {
    let count = |column| -> Result<u64> { Ok(u64::try_from(row.try_get::<i64, _>(column)?)?) };
    Ok(StepInfo {
        step: row.try_get(0)?,
        parts: count(1)?,
        failure: row.try_get(2)?,
        created_at: time_of(row, 3)?,
        done: count(4)?,
        counts: counts(row, 5)?,
        saved_at: time(row, 9)?,
        owned: count(10)?,
        given_up: row.try_get(11)?,
    })
}

/// An answer to [`statements::rejects`].
fn reject_info(row: &PgRow) -> Result<RejectInfo> {
    Ok(RejectInfo {
        step: row.try_get(0)?,
        part: row.try_get(1)?,
        position: json(row.try_get(2)?)?.unwrap_or_default(),
        kind: row.try_get(3)?,
        reason: row.try_get(4)?,
        created_at: time_of(row, 5)?,
        ..RejectInfo::default()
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
        known: &Known,
        connection: &mut PgConnection,
        (job, key): (&str, &str),
        params: &Value,
        (start, lease, alone): (i64, Duration, bool),
    ) -> Result<Opened> {
        // Asked for every time, because another program can bring the tables up to date.
        let version = known.sql("select version from batchwright_version");
        match sqlx::query_scalar(version)
            .fetch_one(&mut *connection)
            .await
        {
            Ok(version) => is_up_to_date(version)?,
            Err(e) if code(&e).as_deref() == Some("42P01") => return Err(no_tables()),
            Err(e) => return Err(e.into()),
        }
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
            // Of two starts that want to be alone, the second one waits here until the first one is written down.
            let lock = if alone { "for no key update" } else { "" };
            let sql = format!(
                "select run, state, params::text, value::text from batchwright_run where job = $1 and key = $2
                order by round desc limit 1 {lock}"
            );
            let query = sqlx::query_as(known.sql(&sql)).bind(job).bind(key);
            let found: Option<(i64, String, Option<String>, Option<String>)> =
                query.fetch_optional(&mut *connection).await?;
            // Somebody can have begun the run anew since the update, or have deleted it. This can have waited for the end of that.
            if let Some((run, state, Some(params), value)) = found {
                break (run, state, params, value);
            }
        };
        let mut other = None;
        let state = match state.as_str() {
            "completed" => RunState::Completed(json(value)?.unwrap_or_default()),
            "abandoned" => RunState::Abandoned,
            _ => {
                let sql = if alone { ALONE } else { START };
                let query = sqlx::query(known.sql(sql)).bind(start).bind(run);
                let query = query.bind(host()).bind(lease.as_secs_f64());
                if let Some(row) = query.fetch_optional(&mut *connection).await? {
                    other = Some(Other {
                        host: row.try_get(0)?,
                        heard: row.try_get(1)?,
                        left: Duration::try_from_secs_f64(row.try_get(2)?).unwrap_or_default(),
                    });
                }
                RunState::Open
            }
        };
        Ok(Opened {
            run,
            state,
            params: serde_json::from_str(&params)?,
            other,
        })
    }

    /// In a transaction that waits. If this returns `false`, nothing of it is to stay.
    async fn fail_in(
        known: &Known,
        tx: &mut PgConnection,
        at: &StepId,
        start: i64,
        (failure, formerly): (&str, &[String]),
    ) -> Result<bool> {
        let (run, step) = (at.run, &*at.step);
        let query = sqlx::query(known.sql(AT_WORK)).bind(run).bind(start);
        if query.fetch_optional(&mut *tx).await?.is_none() {
            return Ok(false);
        }
        // Somebody may be saving the last part. Nobody must see the step done before this and failed after it.
        hold(tx, known, run, step).await?;
        match state_of_step(tx, known, run, step).await? {
            (false, ..) => {
                if Self::takes_names(known, &mut *tx, at, start, formerly).await? {
                    let query = sqlx::query(known.sql(FAIL)).bind(run).bind(step);
                    query.bind(start).bind(failure).execute(tx).await?;
                } else {
                    return Ok(false);
                }
            }
            (_, true, _) => {}
            _ => end_step(tx, known, run, step, failure).await?,
        }
        Ok(true)
    }

    /// Whether nobody has begun the step under one of its older names. Nobody can do it after this, if the transaction is
    /// committed (R8). The run has to be locked before.
    async fn takes_names(
        known: &Known,
        tx: &mut PgConnection,
        at: &StepId,
        start: i64,
        formerly: &[String],
    ) -> Result<bool> {
        if formerly.is_empty() {
            return Ok(true);
        }
        let names = sqlx::query_scalar(known.sql(NAMES));
        let names = names.bind(at.run).bind(&*at.step).bind(start);
        let names: Vec<bool> = names.bind(formerly).fetch_all(tx).await?;
        Ok(!names.contains(&false))
    }

    /// In a transaction that waits.
    async fn drop_step_in(
        known: &Known,
        tx: &mut PgConnection,
        (job, key): (&str, &str),
        step: &str,
    ) -> Result<()> {
        let (run, state) = Self::lock_run(known, tx, (job, key)).await?;
        if state != "open" {
            return Err(is_not_open((job, key)));
        }
        // An owner can still save after its lease has run out.
        hold(tx, known, run, step).await?;
        let why = match state_of_step(tx, known, run, step).await? {
            (false, ..) => "is not one of them",
            (_, true, _) => "is done",
            (.., true) => "has a part on which somebody works",
            _ => return end_step(tx, known, run, step, TAKEN_OUT).await,
        };
        let what = format!(
            "of the steps of the run `{key}` of `{job}`, `{step}` cannot be taken out: it {why}"
        );
        Err(misuse(what))
    }

    /// In a transaction.
    async fn finish_in(
        known: &Known,
        tx: &mut PgConnection,
        run: i64,
        start: i64,
        ending: &Ending,
        begun: &[String],
    ) -> Result<Vec<String>> {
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
            (Ending::AlreadyCompleted, _) => ("completed", None),
            (Ending::Stopped(why), _) => ("stopped", why.as_ref()),
            (Ending::Failed(failure), _) => ("failed", Some(failure)),
            (Ending::Refused(why), _) => ("refused", Some(why)),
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
        known: &Known,
        connection: &mut PgConnection,
        at: &StepId,
        start: i64,
        inputs: &[Value],
        around: Option<&Claim>,
        seen: &[String],
    ) -> Result<(Vec<String>, bool)> {
        let query = sqlx::query_as(known.sql(&statements::split()))
            .bind(at.run)
            .bind(&*at.step)
            .bind(start)
            .bind(inputs.iter().map(text).collect::<Vec<_>>())
            .bind(seen)
            .bind(around.map_or(0, |claim| claim.owner));
        let (lost, split): (Option<Vec<String>>, bool) = query.fetch_one(connection).await?;
        Ok((lost.unwrap_or_default(), split))
    }

    /// The same in a transaction, for a step that has older names or many parts. If the run knows it by one of these names, nothing of
    /// this stays (R8).
    async fn split_in(
        &self,
        at: &StepId,
        start: i64,
        inputs: &[Value],
        around: Option<&Claim>,
        (seen, formerly): (&[String], &[String]),
    ) -> Result<(Vec<String>, bool)> {
        let known = self.known().await?;
        // The server looks at the step of each part and at the part of each lease, with plans of its own.
        let begin = match inputs.len() > MANY {
            true => &format!("{BEGIN}; {PLAN_ANEW}"),
            false => BEGIN,
        };
        let mut tx = self.begin_own(begin).await?;
        let mut lost = vec![];
        let split = async {
            // The run comes first, as everywhere.
            let query = sqlx::query(known.sql(WORKS)).bind(at.run).bind(start);
            if query.fetch_optional(&mut *tx).await?.is_none()
                || !Self::takes_names(known, &mut tx, at, start, formerly).await?
            {
                return Ok(false);
            }
            let split = Self::split_on(known, &mut tx, at, start, inputs, around, seen);
            let (undone, split) = split.await?;
            lost = undone;
            Ok(split)
        };
        let split = split.await;
        let is_split = *split.as_ref().unwrap_or(&false);
        tx.keep_if(split).await?;
        Ok((lost, is_split))
    }

    async fn take_on(
        known: &Known,
        connection: &mut PgConnection,
        at: &StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        (except, seen): (&[i32], &[String]),
    ) -> Result<Take> {
        let (run, step) = (at.run, &*at.step);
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
            let parts = usize::try_from(claim.parts).unwrap_or(0);
            known.large.is_there(at, parts);
            return Ok(Take::Part(claim));
        }
        let query = sqlx::query_as(known.sql(&statements::left()))
            .bind(run)
            .bind(step)
            .bind(except)
            .bind(0_i64)
            .bind(VANISHED_LIMIT)
            .bind(start);
        let left: Option<(bool, bool, bool, bool, Vec<i32>)> =
            query.fetch_optional(&mut *connection).await?;
        Ok(match left {
            Some((_, true, false, ..)) => {
                let query = sqlx::query(known.sql(DONE)).bind(run).bind(step);
                Take::Done(done(&query.fetch_one(connection).await?)?)
            }
            None | Some((false, ..)) => Take::Closed,
            Some((_, false, ..)) => Take::NotSplit,
            Some((.., true, _)) => {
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

    /// Puts the save into the transaction. Says whether the lease of the part is still there although it is done now.
    async fn save_in(
        &self,
        tx: &mut PgTx,
        claim: &Claim,
        save: &Save,
    ) -> Result<bool, CommitError> {
        let refused = |e: sqlx::Error| CommitError::Refused(of_the_engine(e.into()));
        let known = self.known().await.map_err(CommitError::Refused)?;
        let count = |n: u64| i64::try_from(n).map_err(|e| CommitError::Refused(e.into()));
        let (positions, (kinds, reasons)) = columns(&save.rejects);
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
        let has_lease = match query.fetch_one(&mut **tx).await.map_err(refused)? {
            (true, _, has_lease) => has_lease,
            (_, true, _) => return Err(CommitError::NotOwner),
            (_, false, _) => return Err(CommitError::Ended),
        };
        // After the save, because from there on nobody can split a step inside of this part.
        if let Some(inside) = &save.inside {
            let undone = undone(tx, known, claim.at.run, &inside.within, &inside.begun).await;
            let undone = undone.map_err(refused)?;
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        Ok(has_lease)
    }

    /// In a transaction that waits.
    async fn settle_in(
        known: &Known,
        tx: &mut PgConnection,
        claim: &Claim,
        seq: i64,
    ) -> Result<Settled> {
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
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        Box::pin(async move {
            let known = self.known().await?;
            let start = (start, lease, alone);
            let opened = if alone {
                // The lock on the run has to last until the start is written down.
                let mut tx = self.begin_own(BEGIN).await?;
                let opened = Self::open_on(known, &mut tx, (job, key), params, start).await;
                tx.end(opened).await
            } else {
                let mut connection = self.lend().await?;
                let opened = Self::open_on(known, &mut connection, (job, key), params, start);
                let opened = opened.await;
                connection.back();
                opened
            };
            opened.map_err(of_the_engine)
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
            let known = self.known().await?;
            let mut tx = self.begin_own(BEGIN).await?;
            let undone = Self::finish_in(known, &mut tx, run, start, ending, begun);
            let undone = undone.await;
            tx.end(undone).await.map_err(of_the_engine)
        })
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(async move {
            let (known, mut connection) = self.lend_for_tables().await?;
            let unfinished = async {
                let query = sqlx::query_as(known.sql(&statements::unfinished()));
                let query = query.bind(run).bind(within).bind(end_of(within));
                let query = query.bind(begun);
                let rows: Vec<(String, bool)> = query.fetch_all(&mut *connection).await?;
                let rows = rows.into_iter();
                Ok(rows
                    .map(|(step, owned)| Unfinished { step, owned })
                    .collect())
            };
            let unfinished: Result<_> = unfinished.await;
            connection.back();
            unfinished.map_err(of_the_engine)
        })
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let (known, mut connection) = self.lend_for_tables().await?;
            let begun = async {
                let query = sqlx::query_scalar(known.sql(BEGUN));
                let query = query.bind(run).bind(within).bind(end_of(within));
                Ok(query.fetch_all(&mut *connection).await?)
            };
            let begun: Result<_> = begun.await;
            connection.back();
            begun.map_err(of_the_engine)
        })
    }

    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
        formerly: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            let split = match formerly.is_empty() && inputs.len() <= MANY {
                true => {
                    let (known, mut connection) = self.lend_for_tables().await?;
                    let split =
                        Self::split_on(known, &mut connection, at, start, inputs, around, seen);
                    let split = split.await;
                    connection.back();
                    split
                }
                false => {
                    let names = (seen, formerly);
                    self.split_in(at, start, inputs, around, names).await
                }
            };
            let (lost, is_split) = split.map_err(of_the_engine)?;
            if is_split {
                self.known().await?.large.is_there(at, inputs.len());
            }
            Ok(lost)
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
            let (known, mut connection) = self.lend_for_tables().await?;
            let wanted = (except, seen);
            let taken = Self::take_on(known, &mut connection, at, start, owner, lease, wanted);
            let taken = taken.await;
            connection.back();
            taken.map_err(of_the_engine)
        })
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        Box::pin(async move {
            let (known, mut connection) = self.lend_for_tables().await?;
            let done = async {
                let query = sqlx::query(known.sql(&statements::done_only()));
                let query = query.bind(at.run).bind(&*at.step);
                let row = query.fetch_optional(&mut *connection).await?;
                row.as_ref().map(done).transpose()
            };
            let done: Result<_> = done.await;
            connection.back();
            done.map_err(of_the_engine)
        })
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        Box::pin(async move {
            let (known, mut connection) = self.lend_for_tables().await?;
            let rejected = async {
                let sql = "select coalesce(sum(rejected), 0)::bigint from batchwright_part where run = $1 and step = $2";
                let query = sqlx::query_scalar(known.sql(sql));
                let query = query.bind(at.run).bind(&*at.step);
                let rejected: i64 = query.fetch_one(&mut *connection).await?;
                Ok(u64::try_from(rejected)?)
            };
            let rejected: Result<_> = rejected.await;
            connection.back();
            rejected.map_err(of_the_engine)
        })
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            let known = self.known().await?;
            let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
            let failed = Self::fail_in(known, &mut tx, at, start, (failure, formerly)).await;
            tx.keep_if(failed).await.map_err(of_the_engine)
        })
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        Box::pin(async move {
            let mut own = self.connections.own(&self.connections.beats).await?;
            let known = self.known_on(&mut own).await?;
            let beat = Self::beat_on(known, &mut own, (start, lease), owners).await;
            let beat = beat.map_err(of_the_engine)?;
            own.back();
            Ok(beat)
        })
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            let (known, mut connection) = self.lend_for_tables().await?;
            let released = async {
                // The second condition is there for the index.
                let sql = "update batchwright_lease set owner = 0 where owner = $1 and owner <> 0";
                let query = sqlx::query(known.sql(sql)).bind(owner);
                query.execute(&mut *connection).await?;
                Ok(())
            };
            let released: Result<_> = released.await;
            connection.back();
            released.map_err(of_the_engine)
        })
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        Box::pin(self.connections.room(is_urgent))
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<PgTx>> {
        Box::pin(async move {
            // If this process is frozen or killed in the transaction, the database ends it, so that
            // its locks are gone when the part has the next owner.
            let limit = claim.lease.as_millis().min(i32::MAX as u128);
            let mark = format!("{}/{}", claim.owner, TRANSACTIONS.fetch_add(1, Relaxed));
            let mut sql = format!(
                "begin; set local batchwright.tx = 'open'; set batchwright.mark = '{mark}';
                set local idle_in_transaction_session_timeout = {limit}"
            );
            if self.known.get().is_some_and(|known| known.watches) {
                sql += &format!("; set local client_connection_check_interval = {limit}");
            }
            let (connection, process) = self.connections.lend(Some(&sql)).await?;
            Ok(PgTx {
                connection,
                process,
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
            let known = self.known().await.map_err(CommitError::Unknown)?;
            let all = "set constraints all immediate";
            let checked = match tx.ask(known, all, claim).await {
                Ok(asked) if !asked.is_open => return Err(CommitError::Ended),
                Ok(asked) if !asked.is_owned => return Err(CommitError::NotOwner),
                Ok(asked) if asked.is_now => return Ok(()),
                // What it sees can be from before the next owner.
                Ok(_) => Ok(()),
                Err(e) => Err(CommitError::Refused(e.into())),
            };
            match tx.why(known, claim).await {
                Ok(Some(why)) => Err(why),
                Ok(None) => checked,
                Err(e) => Err(CommitError::Unknown(e.into())),
            }
        })
    }

    fn commit<'a>(
        &'a self,
        mut tx: PgTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let saved = self.save_in(&mut tx, claim, save).await;
            let has_lease = saved.as_ref().is_ok_and(|has_lease| *has_lease);
            if let Err(mut e) = saved {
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
            if let (Ok(()), true, Some(known)) = (&committed, has_lease, self.known.get()) {
                let forget = sqlx::query(known.sql(FORGET)).bind(claim.at.run);
                let forget = forget.bind(&*claim.at.step).bind(claim.part);
                let _ = forget.bind(claim.owner).execute(&mut *tx).await;
            }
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
            let known = self.known().await?;
            let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
            let settled = Self::settle_in(known, &mut tx, claim, seq).await;
            tx.end(settled).await
        })
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        errors::cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        errors::words(error)
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let given_up = self.change_run("give up the run", (job, key), move |state| {
            if state == "completed" {
                return Err(misuse(format!("the run `{key}` of `{job}` is completed")));
            }
            Ok(&[
                "update batchwright_run set state = 'abandoned', ended_at = clock_timestamp() where run = $1 and state = 'open'",
                // Waits for the chunks that are being committed. After this the owners cannot save.
                "update batchwright_part set owner = 0 where run = $1 and not done",
                "update batchwright_lease set owner = 0 where run = $1",
            ])
        });
        Box::pin(async { given_up.await.map(drop) })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let begun = self.change_run("begin the run anew", (job, key), move |state| {
                if state == "open" {
                    return Err(is_open((job, key)));
                }
                Ok(&["insert into batchwright_run (job, key, round) select job, key, round + 1 from batchwright_run where run = $1"])
            });
            begun.await.map(drop).map_err(|e| {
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
        let unblocked = self.change_run("unblock the run", (job, key), |_| {
            Ok(&["update batchwright_lease set owner = 0, vanished = 0
                where run = $1 and (owner = 0 or until < clock_timestamp())"])
        });
        Box::pin(async { unblocked.await.map(drop) })
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        Box::pin(self.change_run("stop the run", (job, key), move |state| {
            if state != "open" {
                return Err(is_not_open((job, key)));
            }
            Ok(&[concat!(
                "update batchwright_start set stop = true where run = $1 and ",
                is_alive!()
            )])
        }))
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let dropped = async {
                let known = self.known().await?;
                let mut tx = self.begin_own(BEGIN_TO_WAIT).await?;
                let dropped = Self::drop_step_in(known, &mut tx, (job, key), step).await;
                tx.end(dropped).await
            };
            let dropped = limited(dropped).await;
            dropped.map_err(|e| error("take a step out of the run", e))
        })
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        Box::pin(self.look("read the runs", async move |known, connection| {
            query.refuse_new()?;
            let runs = sqlx::query(known.sql(&statements::runs()));
            let runs = runs.bind(query.of_job()).bind(query.is_open());
            let runs = runs.bind(i64::from(query.most()));
            let rows = runs.fetch_all(connection).await?;
            rows.iter().map(run_info).collect()
        }))
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        Box::pin(
            self.look("read the steps of a run", async move |known, connection| {
                let query = sqlx::query(known.sql(&statements::steps()));
                let query = query.bind(run).bind(VANISHED_LIMIT);
                let rows = query.fetch_all(connection).await?;
                rows.iter().map(step_info).collect()
            }),
        )
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        let what = "read the items of a run that were set aside";
        Box::pin(self.look(what, async move |known, connection| {
            let query = sqlx::query(known.sql(&statements::rejects())).bind(run);
            let query = query.bind(i64::try_from(skip)?).bind(i64::from(limit));
            let rows = query.fetch_all(connection).await?;
            rows.iter().map(reject_info).collect()
        }))
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        Box::pin(async move {
            let mut deleted = 0;
            loop {
                let some = self.look("delete old runs", async |known, connection| {
                    let ended = ended.min(HUNDRED_YEARS).as_secs_f64();
                    let query = sqlx::query(known.sql(DELETE)).bind(ended);
                    Ok(query.execute(connection).await?.rows_affected())
                });
                match some.await? {
                    0 => return Ok(deleted),
                    some => deleted += some,
                }
            }
        })
    }
}
