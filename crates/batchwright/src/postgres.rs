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
mod each;
mod errors;
mod rows;
mod statements;

use crate::progress::Times;
use crate::shared::NoAnswer;
use crate::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Finished, Fut, HUNDRED_YEARS, Opened,
    Other, Reject, RejectInfo, Room, RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId,
    StepInfo, Store, TAKEN_OUT, Take, Totals, Unfinished, VANISHED_LIMIT, Work, WorkInfo, host,
    left_in_doubt, limited, noted_file, unknown_state,
};
use crate::{BoxError, Error, ErrorKind, Result};
use connections::{CONNECT, Connections, Lent, Process};
pub use each::each;
pub(crate) use errors::cause;
use errors::{code, error, of_the_engine, severity};
pub use rows::{RowKey, Rows, RowsReader, rows};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow, PgSeverity};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Row};
use statements::{
    ALONE, AT_WORK, BEAT, BEGIN, BEGIN_TO_WAIT, BEGUN, DELETE, DONE, DOUBT, FAIL, FORGET, HAS,
    MANY, NAMES, NOTE, PLAN_ANEW, SAVE, START, WORKS, is_alive,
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

/// The statements that make the tables, with everything in them that this version of the crate needs. [`Pg::prepare`] runs them. They
/// are here for databases that are changed by migrations only.
///
/// ```
/// use batchwright::postgres::{ADDITIONS, SCHEMA};
///
/// // A new database needs only this.
/// std::fs::write(std::env::temp_dir().join("V1__batchwright.sql"), SCHEMA)?;
/// // One with the tables of version 0.1 needs what came after them. The next number comes with a later version, if there is one.
/// for (number, statements) in (1..).zip(ADDITIONS) {
///     std::fs::write(std::env::temp_dir().join(format!("V2_{number}__batchwright.sql")), statements)?;
/// }
/// # Ok::<(), std::io::Error>(())
/// ```
#[doc(alias("ddl", "migration"))]
pub const SCHEMA: &str = include_str!("postgres/schema.sql");

/// The statements that bring older tables up to date, one text for each version: the first one is for tables of version 1.
/// [`Pg::prepare`] runs those that are missing. They are here for databases that are changed by migrations only.
///
/// A program with an older version of the crate refuses the tables after that. Version 2 is the one of 0.1.0, and everything since
/// then is an [addition](ADDITIONS) to it, which shuts nobody out.
pub const UPGRADES: &[&str] = &[include_str!("postgres/upgrade-2.sql")];

/// The statements that add to the tables of version 2 what has come since 0.1.0, one text for each number in the column `additions` of
/// `batchwright_version`: the first one is for tables without any. [`Pg::prepare`] runs those that are missing. They are here for
/// databases that are changed by migrations only, see [`SCHEMA`] for an example.
///
/// Programs with an older version of the crate go on with the tables, also while these run. A program that needs one that is not there
/// says so, before it does anything.
#[doc(alias = "migration")]
pub const ADDITIONS: &[&str] = &[include_str!("postgres/addition-1.sql")];

/// How long [`Pg::prepare`] waits for a lock. Everybody who wants to use the table waits behind it, and the server looks for a deadlock
/// only after a second. So it is always this one that gives way, and never a job that is at work.
const IMPATIENT: &str = "set local lock_timeout = '500ms'; set local statement_timeout = 0";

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
///             .bind(after.unwrap_or(i64::MIN))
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

/// Runs in PostgreSQL. The tables are found through the `search_path` of the connections, unless their [`schema`](Self::schema) is set.
#[doc(alias = "PostgreSQL")]
#[derive(Debug, Clone)]
pub struct Pg {
    connections: Arc<Connections>,
    schema: Option<Arc<str>>,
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
    /// Whether the savepoint of the engine was set in it.
    has_savepoint: bool,
    /// Whether it was undone already, and its connection is ready for the next one.
    is_over: bool,
}

/// The savepoint of the engine. Those of sqlx have other names, and a function can have some of its own.
const SAVEPOINT: &str = "savepoint batchwright";
const BACK: &str = "rollback to savepoint batchwright";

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
    /// only stays if it was committed. `is_aborted` is whether the server has said already that this is so.
    async fn has_ended(&mut self, is_aborted: bool) -> Result<bool, sqlx::Error> {
        if !is_aborted {
            match self.setting("", "tx").await {
                Err(sqlx::Error::Database(_)) => {}
                open => return Ok(open?.as_deref() != Some("open")),
            }
        }
        // The new one is there to be rolled back like any other.
        let mark = self.setting("rollback; begin;", "mark").await?;
        Ok(mark.as_ref() == Some(&self.mark))
    }

    /// Goes back to our savepoint, whatever the database has said since then, and asks what there is to know.
    async fn go_back(&mut self, known: &Known, claim: &Claim) -> Result<(), CommitError> {
        let refused = match self.ask(known, BACK, claim).await {
            Ok(asked) if asked.is_owned => return Ok(()),
            // With a higher isolation level nobody sees the next owner in here. Then a later answer says so.
            Ok(_) => return Err(CommitError::NotOwner),
            // This is another transaction, which the function has begun, or there is none.
            Err(e) if errors::has_no_savepoint(&e) => return Err(CommitError::Ended),
            Err(e) => e,
        };
        match self.why(known, claim, false).await {
            Ok(Some(why)) => Err(why),
            Ok(None) => Err(CommitError::Refused(refused.into())),
            Err(e) => Err(CommitError::Unknown(e.into())),
        }
    }

    /// What there is to say about a transaction that will be undone, whatever the database has said to it: the function has
    /// ended it, or the part has another owner by now (R21). Nothing can be done in it after this.
    async fn why(
        &mut self,
        known: &Known,
        claim: &Claim,
        is_aborted: bool,
    ) -> Result<Option<CommitError>, sqlx::Error> {
        if self.has_ended(is_aborted).await? {
            return Ok(Some(CommitError::Ended));
        }
        let asked = self.ask(known, "rollback", claim).await?;
        self.is_over = true;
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
    /// With PgBouncer in between, jobs work in its modes `session` and `transaction`. It needs two settings for that, which are [on the
    /// page for production](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/production.md#pgbouncer).
    ///
    /// Fails at once if the server refuses the connection, or if the address cannot be read. That is an error of the kind
    /// [`Misuse`](ErrorKind::Misuse), because nobody gets further by trying again.
    pub async fn connect(address: &str) -> Result<Self, Error> {
        let connected = async {
            let options = address.parse::<PgConnectOptions>().map_err(|e| {
                let what = "the address of the database cannot be read";
                Error::new(ErrorKind::Misuse, what).because(e)
            })?;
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
    /// [`max_transactions`](Self::max_transactions), and up to four more: two for saving and taking parts, one for the
    /// heartbeat, and one to ask whether a transaction is still there and to write down what each start has done. So with a pool of
    /// 10 connections a process can have 24 in all. They stay open until the `Pg` and its clones are dropped. A `before_acquire` and an `after_release`
    /// are not called for them.
    ///
    /// [`pool_options`] makes a pool that also gets over connections that have gone silent.
    pub fn new(pool: PgPool) -> Self {
        let most = pool.options().get_max_connections() as usize;
        Pg {
            connections: Arc::new(Connections::new(pool, most)),
            schema: None,
            known: Arc::default(),
        }
    }

    /// Keeps the tables in this schema, wherever the `search_path` of the connections leads. So they can be apart from those of the
    /// program, or several programs can each have their own.
    ///
    /// It is only about the tables of the engine. A function of the job finds its own tables through the `search_path`, as before.
    /// [`prepare`](Self::prepare) makes the schema as well, if it is not there. If migrations make the tables, run [`SCHEMA`] with this
    /// schema as the `search_path`. Tables that are somewhere else already are not found any more: move each of them with
    /// `alter table .. set schema ..` while no job is at work.
    ///
    /// Call it before the first use.
    ///
    /// ```no_run
    /// # use batchwright::{Result, postgres::Pg};
    /// # async fn example() -> Result<()> {
    /// let store = Pg::connect("postgres://localhost/shop").await?.schema("batch");
    /// store.prepare().await?; // makes the schema `batch` with `batch.batchwright_run` and the others
    /// # Ok(()) }
    /// ```
    #[must_use = "it returns the store that has this"]
    pub fn schema(self, name: &str) -> Self {
        Pg {
            schema: Some(name.into()),
            known: Arc::default(),
            ..self
        }
    }

    /// In how many transactions the functions of a job can work at the same time in this process, 1 at least. As many as the
    /// pool may have connections unless set.
    ///
    /// If more parts than this work in transactions, the others wait for as long as it takes. They keep their parts meanwhile,
    /// which another process could work on. So let [`each`](crate::Parts::each) work on no more of them at once than that.
    ///
    /// Call it before the first use. The connections that were opened before are left to the clones made before.
    #[must_use = "it returns the store that has this"]
    pub fn max_transactions(self, most: usize) -> Self {
        let pool = self.pool().clone();
        Pg {
            connections: Arc::new(Connections::new(pool, most)),
            ..self
        }
    }

    /// The pool, for the functions of a job that read from the database themselves.
    pub fn pool(&self) -> &PgPool {
        self.connections.pool()
    }

    /// Creates the tables, or adds what is missing in them. Does nothing if nothing is. So every program can call it before its first
    /// start, also many at the same moment.
    ///
    /// Jobs can be at work meanwhile, and programs with version 0.1.0 as well. They go on with the tables after that. To change a table
    /// this waits for the transactions that use it, and whoever comes after waits for this. So it gives way after half a second, and
    /// tries again. If something else keeps a table for two minutes, such as a backup, it fails with an error of the kind
    /// [`Unavailable`](ErrorKind::Unavailable), has changed nothing, and can be called again.
    ///
    /// The role needs the right to create tables in the schema, and has to own those that are there. For a role that may not, somebody
    /// else runs the statements in [`SCHEMA`] or [`ADDITIONS`]. If nothing is missing, this needs no more than the right to read
    /// `batchwright_version`.
    ///
    /// Tables that a newer version of the crate has added to stay as they are. Those of version 1, from 0.0.1, are brought up to date
    /// as well, and from then on programs with 0.0.1 are refused.
    ///
    /// ```no_run
    /// # use batchwright::{Result, postgres::Pg};
    /// # async fn example() -> Result<()> {
    /// let store = Pg::connect("postgres://localhost/shop").await?;
    /// store.prepare().await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias("create_tables", "migrate"))]
    pub async fn prepare(&self) -> Result<(), Error> {
        // Why it did not work the last time.
        let mut reason = None;
        let prepared = async {
            let mut pause = Duration::from_millis(20);
            loop {
                match self.add_what_is_missing().await {
                    Err(e) if errors::gives_way(&*e) => reason = Some(e),
                    done => return done,
                }
                sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(1));
            }
        };
        let prepared = limited(prepared).await;
        prepared.map_err(|e| {
            let reason = reason.filter(|_| e.is::<NoAnswer>());
            error("prepare the tables", reason.unwrap_or(e))
        })
    }

    async fn add_what_is_missing(&self) -> Result<()> {
        let here = self.here();
        // This is so each time but the first one, and then nobody has to wait for anybody.
        let mut connection = self.lend().await?;
        let found = Found::at(&mut connection, &here).await;
        connection.back();
        if let Some(found) = found?
            && found.missing()?.is_empty()
        {
            return Ok(());
        }
        let mut tx = self.begin_own(&format!("{BEGIN}; {IMPATIENT}")).await?;
        let added = async {
            // Others may be doing the same right now.
            sqlx::query("select pg_advisory_xact_lock(hashtext('batchwright'))")
                .execute(&mut *tx)
                .await?;
            let found = Found::at(&mut tx, &here).await?;
            // Everything has to be where the other tables are, also if the `search_path` begins with another schema.
            let (schema, statements) = match &found {
                Some(found) => (Some(&*found.schema), found.missing()?),
                None => (self.schema.as_deref(), vec![SCHEMA]),
            };
            if let Some(schema) = schema {
                // The server refuses `if not exists` to a role that may only make tables in it.
                let there =
                    "select exists (select from pg_catalog.pg_namespace where nspname = $1)";
                let there = sqlx::query_scalar(there).bind(schema);
                let make = match there.fetch_one(&mut *tx).await? {
                    true => String::new(),
                    false => format!("create schema if not exists {}; ", quoted(schema)),
                };
                let sql = format!("{make}set local search_path to {}", quoted(schema));
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut *tx).await?;
            }
            for sql in statements {
                sqlx::raw_sql(sql).execute(&mut *tx).await?;
            }
            Ok(())
        };
        let added = added.await;
        tx.end(added).await
    }

    /// What the names of the tables begin with for somebody who looks for them.
    fn here(&self) -> String {
        match &self.schema {
            Some(schema) => format!("{}.batchwright_", quoted(schema)),
            None => "batchwright_".into(),
        }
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

    /// A transaction for a function of a job, with all of this in one message.
    async fn begin_for(&self, claim: &Claim, has_savepoint: bool) -> Result<PgTx> {
        // If this process is frozen or killed in the transaction, the database ends it, so that
        // its locks are gone when the part has the next owner.
        let limit = claim.lease.as_millis().min(i32::MAX as u128);
        let mark = format!("{}/{}", claim.owner, TRANSACTIONS.fetch_add(1, Relaxed));
        let mut sql = format!(
            "begin; set local batchwright.tx = 'open'; set batchwright.mark = '{mark}';
            set local idle_in_transaction_session_timeout = {limit}"
        );
        if self.known.get().is_some_and(|known| known.watches) {
            // A statement that was cut off goes on until the server notices, and its locks hold up the next start.
            let often = limit.min(2_000);
            sql += &format!("; set local client_connection_check_interval = {often}");
        }
        if has_savepoint {
            sql += &format!("; {SAVEPOINT}");
        }
        let (connection, process) = self.connections.lend(Some(&sql)).await?;
        Ok(PgTx {
            connection,
            process,
            mark,
            lease: claim.lease,
            has_savepoint,
            is_over: false,
        })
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
        let here = self.here();
        let find_out = async || {
            let found = Found::at(&mut *connection, &here).await?;
            let found = found.ok_or_else(no_tables)?;
            found.is_enough()?;
            let names = format!("{}.batchwright_", quoted(&found.schema));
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

    async fn note_on(
        known: &Known,
        connection: &mut PgConnection,
        run: i64,
        start: i64,
        work: &[Work],
    ) -> Result<()> {
        let seconds = |time: Duration| time.as_secs_f64();
        let number = |number: u64| i64::try_from(number).unwrap_or(i64::MAX);
        let numbers = |one: fn(&Work) -> u64| -> Vec<i64> {
            work.iter().map(|work| number(one(work))).collect()
        };
        let times = |one: fn(&Times) -> Duration| -> Vec<i64> {
            let times = work.iter().map(|work| one(&work.times).as_millis());
            times
                .map(|time| i64::try_from(time).unwrap_or(i64::MAX))
                .collect()
        };
        let parts = work
            .iter()
            .map(|work| i32::try_from(work.parts).unwrap_or(i32::MAX));
        let query = sqlx::query(known.sql(NOTE))
            .bind(run)
            .bind(start)
            .bind(work.iter().map(|work| &*work.step).collect::<Vec<_>>())
            .bind(
                work.iter()
                    .map(|work| seconds(work.began))
                    .collect::<Vec<_>>(),
            )
            .bind(
                work.iter()
                    .map(|work| work.ended.map(seconds))
                    .collect::<Vec<_>>(),
            )
            .bind(work.iter().map(|work| work.ending).collect::<Vec<_>>())
            .bind(
                work.iter()
                    .map(|work| work.failure.as_deref())
                    .collect::<Vec<_>>(),
            )
            .bind(parts.collect::<Vec<_>>())
            .bind(numbers(|work| work.counts.read))
            .bind(numbers(|work| work.counts.written))
            .bind(numbers(|work| work.counts.rejected))
            .bind(numbers(|work| work.counts.in_doubt))
            .bind(numbers(|work| work.times.chunks))
            .bind(numbers(|work| work.times.tries))
            .bind(times(|times| times.read))
            .bind(times(|times| times.work))
            .bind(times(|times| times.write))
            .bind(times(|times| times.save))
            .bind(times(|times| times.wait));
        query.execute(connection).await?;
        Ok(())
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
        let (run, state) =
            found.ok_or_else(|| misuse(format!("there is no run `{key}` of `{job}`")))?;
        match state.as_str() {
            "open" | "completed" | "abandoned" => Ok((run, state)),
            other => Err(unknown_state(other).into()),
        }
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

/// The tables that are there.
struct Found {
    version: i32,
    /// How much was added to them since 0.1.0.
    additions: i32,
    /// Where they are.
    schema: String,
}

/// How many additions this crate needs.
const NEEDED: i32 = ADDITIONS.len() as i32;

impl Found {
    /// Those whose names begin like this, if there are any.
    async fn at(connection: &mut PgConnection, here: &str) -> Result<Option<Self>> {
        // `to_regclass` alone goes by what the session has seen before, also after somebody has made the table. But a statement about a
        // table takes notice of that.
        let there = "select exists (select from pg_catalog.pg_class where oid = to_regclass($1 || 'version'))";
        let there = sqlx::query_scalar(there).bind(here);
        if !there.fetch_one(&mut *connection).await? {
            return Ok(None);
        }
        let sql = AssertSqlSafe(format!(
            "{}, (
                select n.nspname::text from pg_class c join pg_namespace n on n.oid = c.relnamespace where c.oid = v.tableoid
            ) from {here}version v",
            statements::VERSION
        ));
        let found: Result<Option<(i32, Option<i32>, String)>, _> =
            sqlx::query_as(sql).fetch_optional(connection).await;
        match found {
            Ok(found) => Ok(found.map(|(version, additions, schema)| Found {
                version,
                additions: additions.unwrap_or(0),
                schema,
            })),
            // Somebody has removed them just now.
            Err(e) if code(&e).as_deref() == Some("42P01") => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn is_enough(&self) -> Result<()> {
        is_enough(self.version, self.additions)
    }

    /// What has to be done to these tables. The first upgrade is for those of version 1, and the first addition for those without any.
    fn missing(&self) -> Result<Vec<&'static str>> {
        let upgrades = match self.version.checked_sub(1).map(usize::try_from) {
            Some(Ok(done)) if done <= UPGRADES.len() => &UPGRADES[done..],
            _ => return self.is_enough().map(|()| vec![]),
        };
        let added = usize::try_from(self.additions).unwrap_or(0);
        let additions = ADDITIONS.iter().skip(added);
        Ok(upgrades.iter().chain(additions).copied().collect())
    }
}

fn no_tables() -> BoxError {
    let what = "there are no tables of batchwright. `Pg::prepare` creates them";
    Error::new(ErrorKind::Tables, what).into()
}

/// Refuses tables of another version, and those in which something is missing. More than this program knows is no reason (R6).
fn is_enough(version: i32, additions: i32) -> Result<()> {
    let what = match version {
        VERSION if additions >= NEEDED => return Ok(()),
        VERSION => format!(
            "the tables of batchwright do not have everything that this program needs. Call `Pg::prepare`, which adds it. \
             Programs with an older version can go on meanwhile and after that. They have {additions} additions, and it \
             needs {NEEDED}"
        ),
        other => {
            let what = match other < VERSION {
                true => "`Pg::prepare` brings them up to date",
                false => "It is too old for them",
            };
            format!(
                "the tables of batchwright have version {other}, and this program works with {VERSION}. {what}"
            )
        }
    };
    Err(Error::new(ErrorKind::Tables, what).into())
}

/// A name in the way that SQL has it, whatever is in it.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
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
        for reject in left_in_doubt(&serde_json::from_str(&note)?)? {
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

/// A number that is never negative.
fn count(row: &PgRow, column: usize) -> Result<u64> {
    Ok(u64::try_from(row.try_get::<i64, _>(column)?)?)
}

/// An answer to [`statements::runs`].
fn run_info(row: &PgRow) -> Result<RunInfo> {
    let has_starts = row.try_get::<Option<i64>, _>(16)?.is_some();
    Ok(RunInfo {
        run: row.try_get(0)?,
        job: row.try_get(1)?,
        key: row.try_get(2)?,
        round: row.try_get::<i32, _>(3)?.try_into()?,
        state: row.try_get(4)?,
        params: json(row.try_get(5)?)?,
        value: json(row.try_get(6)?)?,
        created_at: time_of(row, 7)?,
        ended_at: time(row, 8)?,
        counts: counts(row, 9)?,
        left_out: count(row, 13)?,
        at_work: count(row, 14)?,
        starts: count(row, 15)?,
        last_start: has_starts.then(|| start_info(row, 16)).transpose()?,
        unblocked_at: time(row, 24)?,
    })
}

/// A start, with its columns from this one on.
fn start_info(row: &PgRow, first: usize) -> Result<StartInfo> {
    Ok(StartInfo {
        start: row.try_get(first)?,
        host: row.try_get(first + 1)?,
        began_at: time_of(row, first + 2)?,
        seen_at: time_of(row, first + 3)?,
        ended_at: time(row, first + 4)?,
        is_alive: row.try_get(first + 5)?,
        ending: row.try_get(first + 6)?,
        failure: row.try_get(first + 7)?,
        steps: vec![],
    })
}

/// An answer to [`statements::works`], behind the number of the start.
fn work_info(row: &PgRow) -> Result<WorkInfo> {
    let millis = |column| Ok::<_, BoxError>(Duration::from_millis(count(row, column)?));
    Ok(WorkInfo {
        step: row.try_get(1)?,
        began_at: time_of(row, 2)?,
        seen_at: time_of(row, 3)?,
        ended_at: time(row, 4)?,
        ending: row.try_get(5)?,
        failure: row.try_get(6)?,
        parts: count(row, 7)?,
        counts: counts(row, 8)?,
        times: Times {
            chunks: count(row, 12)?,
            tries: count(row, 13)?,
            read: millis(14)?,
            work: millis(15)?,
            write: millis(16)?,
            save: millis(17)?,
            wait: millis(18)?,
        },
    })
}

/// An answer to [`statements::steps`].
fn step_info(row: &PgRow) -> Result<StepInfo> {
    let given_up = row.try_get::<Vec<i32>, _>(11)?.into_iter();
    let given_up = given_up.map(usize::try_from).collect::<Result<_, _>>()?;
    let noted = json(row.try_get(12)?)?.unwrap_or_else(|| Value::Array(vec![]));
    let noted: Vec<(i32, Value)> = serde_json::from_value(noted)?;
    let files = noted
        .iter()
        .filter_map(|(part, note)| noted_file(*part, note));
    Ok(StepInfo {
        step: row.try_get(0)?,
        parts: count(row, 1)?,
        failure: row.try_get(2)?,
        created_at: time_of(row, 3)?,
        done: count(row, 4)?,
        counts: counts(row, 5)?,
        saved_at: time(row, 9)?,
        owned: count(row, 10)?,
        given_up,
        files: files.collect(),
    })
}

/// An answer to [`statements::rejects`].
fn reject_info(row: &PgRow) -> Result<RejectInfo> {
    Ok(RejectInfo {
        step: row.try_get(0)?,
        part: row.try_get::<i32, _>(1)?.try_into()?,
        position: json(row.try_get(2)?)?.unwrap_or_default(),
        kind: row.try_get(3)?,
        reason: row.try_get(4)?,
        created_at: time_of(row, 5)?,
        item: row.try_get(6)?,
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
    for (i, number) in all.into_iter().enumerate() {
        *number = count(row, first + i)?;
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
        let version = format!("{} from batchwright_version v", statements::VERSION);
        let version = sqlx::query_as(known.sql(&version));
        let version: Result<(i32, Option<i32>), _> = version.fetch_one(&mut *connection).await;
        match version {
            Ok((version, additions)) => is_enough(version, additions.unwrap_or(0))?,
            Err(e) if code(&e).as_deref() == Some("42P01") => return Err(no_tables()),
            Err(e) => return Err(e.into()),
        }
        let (run, state, params, value, totals) = loop {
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
            let Some((run, state, Some(params), value)) = found else {
                continue;
            };
            let totals = match state.as_str() {
                "completed" => Self::totals(known, connection, run).await?,
                _ => Some(Totals::default()),
            };
            // It can have been deleted since then as well.
            if let Some(totals) = totals {
                break (run, state, params, value, totals);
            }
        };
        let mut other = None;
        let state = match state.as_str() {
            "completed" => RunState::Completed(json(value)?.unwrap_or_default()),
            "abandoned" => RunState::Abandoned,
            "open" => {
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
            other => return Err(unknown_state(other).into()),
        };
        Ok(Opened {
            run,
            state,
            params: serde_json::from_str(&params)?,
            other,
            totals,
        })
    }

    /// What was done in the run, if it is still there.
    async fn totals(
        known: &Known,
        connection: &mut PgConnection,
        run: i64,
    ) -> Result<Option<Totals>> {
        let query = sqlx::query(known.sql(&statements::totals())).bind(run);
        let row = query.fetch_optional(connection).await?;
        let totals = row.map(|row| {
            Result::Ok(Totals {
                counts: counts(&row, 0)?,
                left_out: count(&row, 4)?,
            })
        });
        totals.transpose()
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
    ) -> Result<Finished> {
        // From here on nobody can split a step, so what is done stays all there is.
        let sql = "select r.state from batchwright_run r join batchwright_start b using (run)
            where r.run = $1 and b.start = $2 for no key update of r";
        let query = sqlx::query_scalar(known.sql(sql)).bind(run).bind(start);
        let state: Option<String> = query.fetch_optional(&mut *tx).await?;
        let is_completed = matches!(ending, Ending::Completed(_));
        let (ending, failure) = match (ending, state.as_deref()) {
            (Ending::Completed(_), None) => {
                let what = "the database does not know this start any more, so it has lost its last commits, probably in a \
                            failover";
                return Err(Error::new(ErrorKind::Database, what).into());
            }
            (_, None) => return Ok(Finished::Ended),
            (Ending::Completed(_), Some("abandoned")) => {
                return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
            }
            (Ending::Completed(_), Some(other)) if !["open", "completed"].contains(&other) => {
                return Err(unknown_state(other).into());
            }
            (Ending::Completed(value), Some(state)) => {
                if state == "open" {
                    let undone = undone(tx, known, run, "", begun).await?;
                    if !undone.is_empty() {
                        return Ok(Finished::Undone(undone));
                    }
                    let query = sqlx::query(known.sql(&statements::complete()));
                    let query = query.bind(run).bind(text(value));
                    query.execute(&mut *tx).await?;
                    // One can be left of a part whose process has died right after the last save.
                    let left = "delete from batchwright_lease where run = $1";
                    let query = sqlx::query(known.sql(left)).bind(run);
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
        if !is_completed {
            return Ok(Finished::Ended);
        }
        let totals = Self::totals(known, tx, run).await?;
        Ok(Finished::Completed(totals.expect("the run is locked")))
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
            claim.settings = json(row.try_get(14)?)?;
            claim.position = json(row.try_get(4)?)?;
            claim.sending = json(row.try_get(5)?)?;
            claim.counts = counts(&row, 6)?;
            claim.again = row.try_get(10)?;
            claim.lease = lease * 2_u32.pow(row.try_get::<i32, _>(11)?.try_into()?);
            claim.saves = row.try_get(12)?;
            claim.parts = row.try_get(13)?;
            known
                .large
                .is_there(at, usize::try_from(claim.parts).unwrap_or(0));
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
        let items = save.rejects.iter().map(|reject| reject.item.as_deref());
        let items: Vec<_> = items.collect();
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
            .bind(reasons)
            .bind(save.settings.as_ref().map(text))
            .bind(items);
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
    ) -> Fut<'a, Result<Finished>> {
        Box::pin(async move {
            let known = self.known().await?;
            let mut tx = self.begin_own(BEGIN).await?;
            let finished = Self::finish_in(known, &mut tx, run, start, ending, begun);
            let finished = finished.await;
            tx.end(finished).await.map_err(of_the_engine)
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

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            if work.is_empty() {
                return Ok(());
            }
            // Not the one of the heartbeat, which would have to wait if somebody has locked this table alone.
            let mut own = self.connections.own(&self.connections.questions).await?;
            let known = self.known_on(&mut own).await?;
            let noted = Self::note_on(known, &mut own, run, start, work).await;
            noted.map_err(of_the_engine)?;
            own.back();
            Ok(())
        })
    }

    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            let questions = &self.connections.questions;
            // It has given one before it is there.
            self.connections.own(questions).await?.back();
            Ok(())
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
        Box::pin(self.begin_for(claim, false))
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

    fn has_savepoints(&self) -> bool {
        true
    }

    fn begin_with_savepoint<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<PgTx>> {
        Box::pin(self.begin_for(claim, true))
    }

    fn savepoint<'a>(&'a self, tx: &'a mut PgTx) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            // A second one with this name would only hide the first one.
            let first = match std::mem::replace(&mut tx.has_savepoint, true) {
                true => format!("release {SAVEPOINT}; {SAVEPOINT};"),
                false => format!("{SAVEPOINT};"),
            };
            let refused = match tx.setting(&first, "tx").await {
                Ok(open) if open.as_deref() == Some("open") => return Ok(()),
                Ok(_) => return Err(CommitError::Ended),
                Err(e) => e,
            };
            match tx.has_ended(false).await {
                Ok(true) => Err(CommitError::Ended),
                Ok(false) => Err(CommitError::Refused(refused.into())),
                Err(e) => Err(CommitError::Unknown(e.into())),
            }
        })
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut PgTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let known = self.known().await.map_err(CommitError::Unknown)?;
            tx.go_back(known, claim).await
        })
    }

    fn check<'a>(&'a self, tx: &'a mut PgTx, claim: &'a Claim) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let known = self.known().await.map_err(CommitError::Unknown)?;
            let all = "set constraints all immediate";
            let mut is_aborted = false;
            let checked = match tx.ask(known, all, claim).await {
                Ok(asked) if !asked.is_open => return Err(CommitError::Ended),
                Ok(asked) if !asked.is_owned => return Err(CommitError::NotOwner),
                Ok(asked) if asked.is_now => return Ok(()),
                // What it sees can be from before the next owner.
                Ok(_) => Ok(()),
                Err(e) => {
                    is_aborted = errors::is_aborted(&e);
                    Err(CommitError::Refused(e.into()))
                }
            };
            match tx.why(known, claim, is_aborted).await {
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
                    && let Ok(Some(why)) = tx.why(known, claim, false).await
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
        Box::pin(async move {
            match tx.is_over {
                true => tx.connection.back(),
                false => tx.connection.rollback().await,
            }
        })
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

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Box::pin(Pg::prepare(self))
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        Box::pin(self.look("ask for the time", async move |_, connection| {
            let now = sqlx::query(AssertSqlSafe(statements::now()));
            time_of(&now.fetch_one(connection).await?, 0)
        }))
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
            Ok(&[
                "update batchwright_run set unblocked_at = clock_timestamp() where run = $1",
                "update batchwright_lease set owner = 0, vanished = 0
                    where run = $1 and (owner = 0 or until < clock_timestamp())",
            ])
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
            let seconds =
                |time: Option<Duration>| time.map(|time| time.min(HUNDRED_YEARS).as_secs_f64());
            let runs = sqlx::query(known.sql(&statements::runs(query)));
            let runs = runs.bind(query.of_job()).bind(query.of_key());
            let runs = runs
                .bind(seconds(query.idle_for()))
                .bind(seconds(query.ended_for()));
            let runs = runs
                .bind(i64::from(query.most()))
                .bind(seconds(query.completed_for()));
            let rows = runs.fetch_all(connection).await?;
            rows.iter().map(run_info).collect()
        }))
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        Box::pin(self.look("read the run", async move |known, connection| {
            let run = sqlx::query(known.sql(&statements::find()))
                .bind(job)
                .bind(key);
            let run = run.bind(None::<f64>).bind(None::<f64>).bind(1_i64);
            let run = run.bind(None::<f64>);
            let row = run.fetch_optional(connection).await?;
            row.as_ref().map(run_info).transpose()
        }))
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        Box::pin(self.look(
            "read the starts of a run",
            async move |known, connection| {
                let starts = sqlx::query(known.sql(&statements::starts()))
                    .bind(run)
                    .bind(i64::from(limit));
                let starts = starts.fetch_all(&mut *connection).await?;
                let starts = starts.iter().map(|row| start_info(row, 0));
                let mut starts = starts.collect::<Result<Vec<_>>>()?;
                let all: Vec<_> = starts.iter().map(|start| start.start).collect();
                let works = sqlx::query(known.sql(&statements::works())).bind(all);
                for row in works.fetch_all(connection).await? {
                    let start: i64 = row.try_get(0)?;
                    if let Some(start) = starts.iter_mut().find(|its| its.start == start) {
                        start.steps.push(work_info(&row)?);
                    }
                }
                Ok(starts)
            },
        ))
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
