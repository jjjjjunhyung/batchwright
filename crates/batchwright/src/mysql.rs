//! Keeps the runs of jobs in MySQL or MariaDB, through sqlx. Needs the feature `mysql`.
//!
//! ```no_run
//! use batchwright::{Cx, Job, Result};
//! use batchwright::mysql::{Mysql, MysqlTx};
//!
//! async fn job(cx: Cx<MysqlTx>) -> Result<()> {
//!     cx.step("old orders").tx(async |tx| {
//!         sqlx::query("delete from orders where at < now() - interval 1 year").execute(&mut **tx).await?;
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! # async fn start() -> Result<()> {
//! let store = Mysql::connect("mysql://localhost/shop").await?;
//! store.prepare().await?; // creates the tables, if they are not there
//! let report = Job::new("clean-up", "2026-12-27").run(&store, job).await?;
//! println!("{report:?}");
//! # Ok(()) }
//! ```

mod answers;
mod calls;
mod connections;
mod each;
mod errors;
mod rows;
mod statements;
mod take;
mod tx;

use crate::shared::NoAnswer;
use crate::source::Fingerprint;
use crate::store::{
    Beat, Cause, Claim, CommitError, Done, Ending, Finished, Fut, Opened, RejectInfo, Room,
    RunInfo, RunQuery, Save, Settled, StartInfo, StepId, StepInfo, Store, Take, Unfinished,
    VANISHED_LIMIT, Work, limited, noted_file,
};
use crate::{BoxError, Error, ErrorKind, Result};
use answers::{
    count, counts, int, is_true, json, reject_info, run_info, small, start_info, time, time_of,
    words, words_if_any, work_info,
};
use calls::Locked;
use connections::{CONNECT, Connections, Lent, ask};
pub use each::each;
pub(crate) use errors::cause;
use errors::{NO_TABLE, TWICE, error, has_met_another, number, number_of, of_the_engine};
pub use rows::{RowKey, Rows, RowsReader, rows};
use serde_json::Value;
use sqlx::mysql::{MySqlArguments, MySqlConnectOptions, MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::{AssertSqlSafe, Connection, MySql, MySqlConnection};
use statements::{BEGIN, BEGIN_TO_WAIT, IS_ALIVE, text};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::error::Error as StdError;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use take::Used;
use tokio::sync::OnceCell;
use tokio::time::{sleep, timeout};
pub use tx::MysqlTx;

/// The version of the tables this crate works with, and how much was added to them since 0.1.0 of the crate. Both mean the same in every
/// database.
const VERSION: i64 = 2;
const NEEDED: i64 = 1 + ADDITIONS.len() as i64;

/// The statements that make the tables. [`Mysql::prepare`] runs them. They are here for databases that are changed by migrations only. The
/// same text is for MySQL and for MariaDB.
///
/// Each statement is committed by itself, as always in these databases, and each can be run again. So if this is cut off in the middle, run
/// all of it once more.
///
/// ```
/// use batchwright::mysql::SCHEMA;
///
/// std::fs::write(std::env::temp_dir().join("V1__batchwright.sql"), SCHEMA)?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[doc(alias("ddl", "migration"))]
pub const SCHEMA: &str = include_str!("mysql/schema.sql");

/// The statements that add to the tables what has come after this version of the crate, one text for each. There is nothing yet, because the
/// tables for MySQL have begun with everything that the others got since 0.1.0. So they have 1 in the column `additions` of
/// `batchwright_version`, and the first text will be for these.
pub const ADDITIONS: &[&str] = &[];

/// Options for a pool that gets rid of connections that do not answer any more. They are for the functions
/// of a job that use the pool themselves, for example to read from it. The engine has connections of its
/// own, see [`Mysql::new`].
///
/// If a server vanishes, for example in a failover, connections to it often do not end but go silent. sqlx asks a connection for a sign
/// of life when somebody takes it out of the pool, and gives up after `acquire_timeout`, which is half a minute. With ten such connections
/// in the pool that is longer than a start tries to go on. With these options a connection has five seconds to answer, when it is taken and
/// when it comes back, and then a new one takes its place.
///
/// A query waits just as long if the server vanishes before it has answered, and the engine cannot see that.
/// So give the queries that a function makes over the pool a time limit as well, and say with
/// [`passing`](crate::passing) that they are worth another try:
///
/// ```no_run
/// # use batchwright::{Pages, Result, pages, passing};
/// # use sqlx::MySqlPool;
/// use std::time::Duration;
/// use tokio::time::timeout;
///
/// # type Order = (i64, String);
/// # fn job(pool: MySqlPool) -> impl batchwright::Source<Item = Order> {
/// let page = move |after: Option<i64>| {
///     let pool = pool.clone();
///     async move {
///         let page = sqlx::query_as("select id, text from orders where id > ? order by id limit 500")
///             .bind(after.unwrap_or(i64::MIN))
///             .fetch_all(&pool);
///         Ok(timeout(Duration::from_secs(60), page).await.map_err(passing)??)
///     }
/// };
/// let orders = pages("id", page, |order: &Order| order.0);
/// # orders }
/// ```
///
/// Everything else is as in [`MySqlPoolOptions::new`]. A `before_acquire` or an `after_release` of your own takes
/// the place of these, so ask the connection there.
pub fn pool_options() -> MySqlPoolOptions {
    MySqlPoolOptions::new()
        .test_before_acquire(false)
        .before_acquire(|connection, _| Box::pin(answers(connection)))
        .after_release(|connection, _| Box::pin(answers(connection)))
}

/// Whether the server gives a sign of life on this connection.
async fn answers(connection: &mut MySqlConnection) -> Result<bool, sqlx::Error> {
    match timeout(Duration::from_secs(5), connection.ping()).await {
        Ok(answer) => answer.map(|()| true),
        Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut).into()),
    }
}

/// Runs in MySQL or MariaDB, in the database that the connections have chosen.
#[doc(alias = "MariaDB")]
#[derive(Debug, Clone)]
pub struct Mysql {
    connections: Arc<Connections>,
    known: Arc<OnceCell<Known>>,
    /// The steps of which somebody was told already that a statement has failed and the function has gone on.
    told: Arc<Mutex<HashSet<StepId>>>,
}

/// What has to be found out only once.
#[derive(Debug)]
struct Known {
    /// What the names of the tables begin with. It has the database in it, because a function of the job may choose another one.
    names: String,
    /// What the names of locks begin with. All databases of a server have them together.
    locks: String,
}

impl Known {
    fn of(database: &str) -> Self {
        let mut its = Fingerprint::default();
        its.add(database.to_lowercase().as_bytes());
        Known {
            names: format!("`{}`.batchwright_", database.replace('`', "``")),
            locks: format!("'batchwright.{}.", its.text()),
        }
    }

    fn sql(&self, statement: &str) -> String {
        let sql = statement.replace("batchwright_", &self.names);
        sql.replace("'batchwright.", &self.locks)
    }

    /// For a statement with values that are bound to it.
    fn query(&self, statement: &str) -> sqlx::query::Query<'static, MySql, MySqlArguments> {
        sqlx::query(AssertSqlSafe(self.sql(statement)))
    }
}

impl Mysql {
    /// Keeps the runs in the database with this address, such as `mysql://user:password@host/name`. For MariaDB it is the same.
    ///
    /// The functions of a job can use the [`pool`](Self::pool), which has the [`pool_options`]. The engine has connections of
    /// its own, see [`new`](Self::new).
    ///
    /// Fails at once if the server refuses the connection. MySQL wants the password over TLS, or with a key of its own. If the program does
    /// not turn on one of them in sqlx (`tls-rustls` or `mysql-rsa`), the error says so.
    pub async fn connect(address: &str) -> Result<Self, Error> {
        let what = "the address of the database cannot be read. It has the form `mysql://user:password@host/name`";
        let unreadable = || Error::new(ErrorKind::Misuse, what);
        // The driver takes one of another database for its own.
        if !["mysql://", "mariadb://"]
            .iter()
            .any(|begin| address.starts_with(begin))
        {
            return Err(unreadable());
        }
        let options = address.parse::<MySqlConnectOptions>();
        let options = options.map_err(|e| unreadable().because(e))?;
        let connected = async {
            // A pool would try again for half a minute, and not say what is wrong after that.
            let connection = timeout(CONNECT, MySqlConnection::connect_with(&options)).await;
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
    /// 10 connections a process can have 24 in all. They stay open until the `Mysql` and its clones are dropped. A `before_acquire` and an
    /// `after_release` are not called for them.
    ///
    /// The connections need a database and the character set `utf8mb4`, which is the usual one of sqlx. A proxy that gives every statement
    /// to another connection to the server does not work, because a transaction has a session of its own here.
    ///
    /// [`pool_options`] makes a pool that also gets over connections that have gone silent.
    pub fn new(pool: MySqlPool) -> Self {
        let most = pool.options().get_max_connections() as usize;
        Mysql {
            connections: Arc::new(Connections::new(pool, most)),
            known: Arc::default(),
            told: Arc::default(),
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
        Mysql {
            connections: Arc::new(Connections::new(pool, most)),
            ..self
        }
    }

    /// The pool, for the functions of a job that read from the database themselves.
    pub fn pool(&self) -> &MySqlPool {
        self.connections.pool()
    }

    /// Creates the tables. Does nothing if they are there. So every program can call it before its first start, also many at the same
    /// moment.
    ///
    /// The database commits each table by itself. If this is cut off in the middle, call it again: until all of them are there nobody works
    /// with them.
    ///
    /// The user needs the right to create tables and to write into them. If nothing is missing, this needs no more than the right to read
    /// `batchwright_version`. For a user that may not, somebody else runs the statements in [`SCHEMA`].
    ///
    /// ```no_run
    /// # use batchwright::{Result, mysql::Mysql};
    /// # async fn example() -> Result<()> {
    /// let store = Mysql::connect("mysql://localhost/shop").await?;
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
                match self.make_what_is_missing().await {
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

    async fn make_what_is_missing(&self) -> Result<()> {
        // This is so each time but the first one, and then nobody has to wait for anybody.
        let (mut connection, _) = self.connections.lend("").await?;
        let found = Found::on(&mut connection).await;
        connection.back();
        if let Some(found) = found? {
            return found.is_enough();
        }
        // Not given back, because it has other limits after this.
        let (mut connection, _) = self.connections.lend("").await?;
        // Others may be doing the same right now. They would not disturb each other, but the server can end one of two that meet. So it
        // does not matter whether there is such a lock. MySQL 9.7 has no `md5` and `sha1` any more.
        let lock = "concat('batchwright.prepare.', left(sha2(database(), 256), 20))";
        let sql = format!("set session lock_wait_timeout = 10; select get_lock({lock}, 60)");
        let _ = ask(&mut connection, sql).await;
        if Found::on(&mut connection).await?.is_none() {
            ask(&mut connection, SCHEMA.into()).await?;
        }
        let _ = ask(&mut connection, format!("do release_lock({lock})")).await;
        connection.close().await;
        Ok(())
    }

    async fn known(&self) -> Result<&Known> {
        if let Some(known) = self.known.get() {
            return Ok(known);
        }
        let (mut connection, _) = self.connections.lend("").await?;
        let known = self.known_on(&mut connection).await;
        connection.back();
        known
    }

    /// Asks on this connection, if nobody has done so before.
    async fn known_on(&self, connection: &mut MySqlConnection) -> Result<&Known> {
        let find_out = async || {
            let found = Found::on(&mut *connection).await?;
            let found = found.ok_or_else(no_tables)?;
            found.is_enough()?;
            Ok(Known::of(&found.database))
        };
        let known = self.known.get_or_try_init(find_out).await;
        known.map_err(of_the_engine)
    }

    /// Some work in a transaction of the engine.
    async fn within<T>(
        &self,
        begin: &[&str],
        work: impl AsyncFnOnce(&Known, &mut Lent) -> Result<T>,
    ) -> Result<T> {
        let known = self.known().await?;
        let (mut tx, _) = self.connections.lend(&begin.join("; ")).await?;
        let worked = work(known, &mut tx).await;
        tx.end(worked).await
    }

    /// Some work with statements that are committed one by one, or that only read.
    async fn on<T>(
        &self,
        work: impl AsyncFnOnce(&Known, &mut MySqlConnection) -> Result<T>,
    ) -> Result<T> {
        let known = self.known().await?;
        let (mut connection, _) = self.connections.lend("").await?;
        let worked = work(known, &mut connection).await;
        connection.back();
        worked.map_err(of_the_engine)
    }

    /// For an operator. Nobody else makes these calls again. Two transactions that meet are no reason to fail, and the server has undone all
    /// of this one.
    fn operate<'a, T: Send + 'a>(
        what: &'static str,
        work: impl Fn() -> Fut<'a, Result<T>> + Send + Sync + 'a,
    ) -> Fut<'a, Result<T, Error>> {
        Box::pin(async move {
            let worked = async {
                let mut pause = Duration::from_millis(10);
                loop {
                    match work().await {
                        Err(e) if has_met_another(&*e) => sleep(pause).await,
                        worked => return worked,
                    }
                    pause = (pause * 2).min(Duration::from_secs(1));
                }
            };
            limited(worked).await.map_err(|e| error(what, e))
        })
    }

    /// Finds the highest round of the run and locks it, does something with its number and its state, and commits. Returns what one of the
    /// statements has found, if there is one that looks for something.
    fn change_run<'a>(
        &'a self,
        what: &'static str,
        (job, key): (&'a str, &'a str),
        statements: impl Fn(&Locked) -> Result<Vec<String>> + Copy + Send + Sync + 'a,
    ) -> Fut<'a, Result<u64, Error>> {
        Self::operate(what, move || {
            Box::pin(self.within(&BEGIN_TO_WAIT, async move |known, tx| {
                let run = Locked::find(known, tx, (job, key)).await?;
                let sql = statements(&run)?.join("; ");
                let answers = ask(tx, known.sql(&sql)).await?;
                let found = answers.iter().find_map(|answer| answer.rows.first());
                found.map_or(Ok(0), |row| count(row, 0))
            }))
        })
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
    version: i64,
    /// How much was added to them since 0.1.0.
    additions: i64,
    /// Where they are.
    database: String,
}

/// What there is to know about the tables.
const ABOUT_TABLES: &str = "select version, additions from batchwright_version";

impl Found {
    /// Nothing if they are not there, or if somebody has only begun to make them.
    async fn on(connection: &mut MySqlConnection) -> Result<Option<Self>> {
        let asked = ask(connection, format!("select database(); {ABOUT_TABLES}")).await;
        let answers = match asked {
            Ok(answers) => answers,
            Err(e) if number(&e).is_some_and(|number| NO_TABLE.contains(&number)) => {
                return Ok(None);
            }
            Err(e) if number(&e) == Some(1046) => {
                let what = "the address of the connections names no database, as `mysql://localhost/shop` does";
                return Err(misuse(what.into()));
            }
            Err(e) => return Err(e.into()),
        };
        let Some(row) = answers[1].rows.first() else {
            return Ok(None);
        };
        Ok(Some(Found {
            version: int(row, 0)?,
            additions: int(row, 1)?,
            database: words(&answers[0].rows[0], 0)?,
        }))
    }

    fn is_enough(&self) -> Result<()> {
        is_enough(self.version, self.additions)
    }
}

fn no_tables() -> BoxError {
    let what = "there are no tables of batchwright. `Mysql::prepare` creates them";
    Error::new(ErrorKind::Tables, what).into()
}

/// Refuses tables of another version, and those in which something is missing. More than this program knows is no reason (R6).
fn is_enough(version: i64, additions: i64) -> Result<()> {
    let what = match version {
        VERSION if additions >= NEEDED => return Ok(()),
        VERSION => format!(
            "the tables of batchwright do not have everything that this program needs. Call `Mysql::prepare`, which adds it. They have \
             {additions} additions, and it needs {NEEDED}"
        ),
        other => format!(
            "the tables of batchwright have version {other}, and this program works with {VERSION}"
        ),
    };
    Err(Error::new(ErrorKind::Tables, what).into())
}

/// Locks the row of the run and returns its state.
fn state_of(run: i64, lock: &str) -> String {
    format!("select state from batchwright_run where run = {run} {lock}")
}

/// So that several can do something in the run at the same time, but nobody can end it meanwhile. And so that nobody else can do anything.
const TOGETHER: &str = "lock in share mode";
const ALONE: &str = "for update";

/// Whether the run knows the start, and that has not ended.
fn is_at_work(run: i64, start: i64) -> String {
    format!(
        "select 1 from batchwright_start where start = {start} and run = {run} and ended_at is null"
    )
}

impl Store for Mysql {
    type Tx = MysqlTx;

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
            // Asked for every time, because another program can bring the tables up to date, or take them away.
            let (connection, answers) = match self.connections.lend(ABOUT_TABLES).await {
                Err(e) if number_of(&*e).is_some_and(|number| NO_TABLE.contains(&number)) => {
                    return Err(no_tables());
                }
                lent => lent?,
            };
            connection.back();
            let version = answers[0].rows.first().ok_or_else(no_tables)?;
            is_enough(int(version, 0)?, int(version, 1)?)?;
            loop {
                let (mut tx, _) = self.connections.lend(&BEGIN.join("; ")).await?;
                let opened =
                    Self::open_in(known, &mut tx, (job, key), params, (start, lease, alone));
                let opened = opened.await;
                // Somebody has begun the run anew meanwhile, has deleted it, or has made it first.
                let is_over = matches!(&opened, Ok(Some(_)) | Err(_));
                let opened = match is_over {
                    true => tx.end(opened).await,
                    false => {
                        tx.rollback().await;
                        continue;
                    }
                };
                if let Some(opened) = opened.map_err(of_the_engine)? {
                    return Ok(opened);
                }
            }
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
            let finished = self.within(&BEGIN, async |known, tx| {
                let most_bytes = tx.made.most_bytes;
                Self::finish_in(known, tx, (run, start), ending, begun, most_bytes).await
            });
            finished.await.map_err(of_the_engine)
        })
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(self.on(async move |known, connection| {
            Self::not_done(known, connection, (run, within), begun, true).await
        }))
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(self.on(async move |known, connection| {
            let answers = ask(connection, known.sql(&statements::begun(run, within))).await?;
            answers[0].rows.iter().map(|row| words(row, 0)).collect()
        }))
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
            let known = self.known().await?;
            let (mut tx, _) = self.connections.lend(&BEGIN.join("; ")).await?;
            let mut lost = vec![];
            let most_bytes = tx.made.most_bytes;
            let split = Self::split_in(
                known,
                &mut tx,
                (at, start, inputs),
                around,
                (seen, formerly),
                most_bytes,
            );
            let split = split.await.map(|(undone, is_split)| {
                lost = undone;
                is_split
            });
            tx.keep_if(split).await.map_err(of_the_engine)?;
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
            let known = self.known().await?;
            // Others can have taken what was free a moment ago.
            for pause in [0, 1, 2, 5, 10] {
                sleep(Duration::from_millis(pause)).await;
                let taken = self.try_to_take(known, at, (start, owner, lease), (except, seen));
                match taken.await {
                    // An earlier call with this number, whose answer was lost, has only now come to its end. The next try finds the part
                    // that it took.
                    Err(e) if number_of(&*e) == Some(TWICE) => {}
                    Ok(None) => {}
                    Ok(Some(taken)) => return Ok(taken),
                    Err(e) => return Err(of_the_engine(e)),
                }
            }
            Ok(Take::Wait)
        })
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        Box::pin(self.on(async move |known, connection| Self::done_on(known, connection, at).await))
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        Box::pin(self.on(async move |known, connection| {
            let sql = format!(
                "select cast(coalesce(sum(rejected), 0) as signed) from batchwright_part where run = {} and step = {}",
                at.run,
                text(&at.step)
            );
            count(&ask(connection, known.sql(&sql)).await?[0].rows[0], 0)
        }))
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
            let (mut tx, _) = self.connections.lend(&BEGIN_TO_WAIT.join("; ")).await?;
            let most_bytes = tx.made.most_bytes;
            let failed = Self::fail_in(known, &mut tx, at, start, (failure, formerly), most_bytes);
            let failed = failed.await;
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
        Box::pin(self.on(async move |known, connection| {
            ask(connection, known.sql(&statements::release(owner).text())).await?;
            Ok(())
        }))
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        Box::pin(self.connections.room(is_urgent))
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<MysqlTx>> {
        Box::pin(self.begin_for(claim))
    }

    fn gone<'a>(&'a self, tx: &MysqlTx) -> Fut<'a, BoxError> {
        Box::pin(self.until_gone(tx))
    }

    fn has_savepoints(&self) -> bool {
        true
    }

    fn savepoint<'a>(&'a self, tx: &'a mut MysqlTx) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(tx.mark_place())
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut MysqlTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.back_to_place(tx, claim))
    }

    fn check<'a>(
        &'a self,
        tx: &'a mut MysqlTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let known = self.known().await.map_err(CommitError::Unknown)?;
            self.look_at(known, tx, claim).await
        })
    }

    fn commit<'a>(
        &'a self,
        tx: MysqlTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.save_and_commit(tx, claim, save))
    }

    fn rollback<'a>(&'a self, tx: MysqlTx) -> Fut<'a, ()> {
        Box::pin(tx.undo())
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(self.within(&BEGIN_TO_WAIT, async move |known, tx| {
            Self::settle_in(known, tx, claim, seq).await
        }))
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        errors::cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        errors::words(error)
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Box::pin(Mysql::prepare(self))
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        Self::operate("ask for the time", move || {
            Box::pin(self.on(async move |known, connection| {
                let answers = ask(connection, known.sql(&statements::now())).await?;
                time_of(answers[0].rows.first().ok_or("there is no answer")?, 0)
            }))
        })
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let given_up = self.change_run("give up the run", (job, key), move |its: &Locked| {
            if its.state == "completed" {
                return Err(misuse(format!("the run `{key}` of `{job}` is completed")));
            }
            let run = its.run;
            Ok(vec![
                format!("update batchwright_run set state = 'abandoned', ended_at = utc_timestamp(6) where run = {run} and state = 'open'"),
                // Waits for the chunks that are being committed. After this the owners cannot save.
                format!("update batchwright_part set owner = 0 where run = {run} and done = 0"),
                format!("update batchwright_lease set owner = 0 where run = {run} and owner <> 0"),
            ])
        });
        Box::pin(async { given_up.await.map(drop) })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let what = "begin the run anew";
        let begun = Self::operate(what, move || {
            Box::pin(self.within(&BEGIN_TO_WAIT, async move |known, tx| {
                let its = Locked::find(known, tx, (job, key)).await?;
                if its.state == "open" {
                    return Err(is_open((job, key)));
                }
                let round = its.round + 1;
                let query = known.query(&format!(
                    "insert into batchwright_run (job, `key`, round, created_at) values (?, ?, {round}, utc_timestamp(6))"
                ));
                query.bind(job).bind(key).execute(&mut **tx).await?;
                Ok(())
            }))
        });
        Box::pin(async move {
            begun.await.map_err(|e| match number_of(&e) {
                // Somebody else has done it at the same moment.
                Some(TWICE) => error(what, is_open((job, key))),
                _ => e,
            })
        })
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let unblocked = self.change_run("unblock the run", (job, key), |its: &Locked| {
            let run = its.run;
            Ok(vec![
                format!("update batchwright_run set unblocked_at = utc_timestamp(6) where run = {run}"),
                format!(
                    "update batchwright_lease set owner = 0, vanished = 0
                    where run = {run} and (owner <> 0 or vanished > 0) and (owner = 0 or until < utc_timestamp(6))"
                ),
            ])
        });
        Box::pin(async { unblocked.await.map(drop) })
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        self.change_run("stop the run", (job, key), move |its: &Locked| {
            if its.state != "open" {
                return Err(is_not_open((job, key)));
            }
            let these = format!(
                "from batchwright_start where run = {} and {IS_ALIVE}",
                its.run
            );
            let stop = these.replacen(
                "from batchwright_start",
                "update batchwright_start set stop = 1",
                1,
            );
            Ok(vec![format!("select count(*) {these} for update"), stop])
        })
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        Self::operate("take a step out of the run", move || {
            Box::pin(async move {
                let known = self.known().await?;
                let (mut tx, _) = self.connections.lend(&BEGIN_TO_WAIT.join("; ")).await?;
                let most_bytes = tx.made.most_bytes;
                let dropped = Self::drop_step_in(known, &mut tx, (job, key), step, most_bytes);
                let dropped = dropped.await;
                tx.end(dropped).await
            })
        })
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        Self::operate("read the runs", move || {
            Box::pin(self.on(async move |known, connection| {
                let mut runs = known.query(&statements::runs(query)).persistent(false);
                for bound in [query.of_job(), query.of_key()].into_iter().flatten() {
                    runs = runs.bind(bound.to_owned());
                }
                let rows = runs.fetch_all(connection).await?;
                rows.iter().map(run_info).collect()
            }))
        })
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        Self::operate("read the run", move || {
            Box::pin(self.on(async move |known, connection| {
                let run = known.query(&statements::find()).bind(job.to_owned());
                let row = run.bind(key.to_owned()).fetch_optional(connection).await?;
                row.as_ref().map(run_info).transpose()
            }))
        })
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        Self::operate("read the starts of a run", move || {
            Box::pin(self.on(async move |known, connection| {
                let answers = ask(connection, known.sql(&statements::starts(run, limit))).await?;
                let starts = answers[0].rows.iter().map(|row| start_info(row, 0));
                let mut starts = starts.collect::<Result<Vec<_>>>()?;
                let all: Vec<_> = starts.iter().map(|start| start.start).collect();
                for row in &ask(connection, known.sql(&statements::works(&all))).await?[0].rows {
                    let start = int(row, 0)?;
                    if let Some(start) = starts.iter_mut().find(|its| its.start == start) {
                        start.steps.push(work_info(row)?);
                    }
                }
                Ok(starts)
            }))
        })
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        Self::operate("read the steps of a run", move || {
            Box::pin(self.on(async move |known, connection| {
                let sql = format!(
                    "{}; {}",
                    statements::steps(run),
                    statements::used(run, "true", 0)
                );
                let answers = ask(connection, known.sql(&sql)).await?;
                let used = answers[1].rows.iter().map(Used::of);
                let mut used = used.collect::<Result<Vec<_>>>()?;
                Used::add_what_is_inside(known, connection, (run, 0), &mut used).await?;
                let mut of_steps: BTreeMap<&str, (u64, BTreeSet<usize>)> = BTreeMap::new();
                for one in &used {
                    let (owned, given_up) = of_steps.entry(&one.step).or_default();
                    if !one.is_free {
                        *owned += 1;
                    } else if one.vanished_for(0) >= VANISHED_LIMIT {
                        given_up.insert(one.part.try_into()?);
                    }
                }
                let info = |row: &MySqlRow| {
                    let step = words(row, 0)?;
                    let (owned, given_up) = of_steps.remove(&*step).unwrap_or_default();
                    Ok(StepInfo {
                        parts: count(row, 1)?,
                        failure: words_if_any(row, 2)?,
                        created_at: time_of(row, 3)?,
                        done: count(row, 4)?,
                        counts: counts(row, 5)?,
                        saved_at: time(row, 9)?,
                        owned,
                        given_up: given_up.into_iter().collect(),
                        files: vec![],
                        step,
                    })
                };
                let steps = answers[0].rows.iter().map(info);
                let mut steps = steps.collect::<Result<Vec<_>>>()?;
                for (row, its) in answers[0].rows.iter().zip(&mut steps) {
                    if is_true(row, 10)? {
                        let files = known.sql(&statements::files(run, &its.step));
                        for noted in &ask(connection, files).await?[0].rows {
                            let note = json(noted, 1)?.unwrap_or_default();
                            its.files.extend(noted_file(small(noted, 0)?, &note));
                        }
                    }
                }
                steps.sort_by(|a, b| (a.created_at, &a.step).cmp(&(b.created_at, &b.step)));
                Ok(steps)
            }))
        })
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        let what = "read the items of a run that were set aside";
        Self::operate(what, move || {
            Box::pin(self.on(async move |known, connection| {
                let sql = statements::rejects(run, skip, limit);
                let answers = ask(connection, known.sql(&sql)).await?;
                answers[0].rows.iter().map(reject_info).collect()
            }))
        })
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        Box::pin(async move {
            let mut deleted = 0;
            loop {
                let some = Self::operate("delete old runs", move || {
                    Box::pin(self.within(&BEGIN, async move |known, tx| {
                        Self::delete_some(known, tx, ended).await
                    }))
                });
                match some.await? {
                    0 => return Ok(deleted),
                    some => deleted += some,
                }
            }
        })
    }
}
