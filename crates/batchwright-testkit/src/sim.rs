//! A database in memory, for tests on tokio's paused clock.
//!
//! [`Sim`] is a [`Store`]. It has the engine's tables, as `docs/tables.md` describes them, and
//! tables of the user. It behaves like PostgreSQL where the engine can tell:
//!
//! - **Transactions** are committed whole or not at all. A transaction sees what is committed and
//!   what it did itself.
//! - **Locks.** A row that an open transaction has changed is locked until that transaction ends.
//!   Another transaction that wants to change the row waits. If two of them wait for each other,
//!   one gets an error with [`Cause::Passing`]. `settle` waits for the row of the part, and so do
//!   the calls that end a step or the run. `take` leaves such a part out.
//! - **After an error** every other statement of the transaction fails, and the commit fails as
//!   well, also if the function of the job swallowed the error. Only a savepoint of the engine is a way back. A database
//!   [without them](Sim::set_savepoints) is like MongoDB.
//! - **A silent transaction** is ended by the database when nothing was heard of it for as long as
//!   the lease of its part. Its rows are free then.
//! - **A commit can be in flight.** The caller has an error or no answer, the rows are still
//!   locked, and the commit takes effect later or never
//!   ([`Fault::InFlight`](crate::process::Fault::InFlight)).
//! - **A failover** loses the last commits and all open transactions ([`Sim::failover`]).
//!
//! Every call takes between 0 and 6 milliseconds of the paused clock, by the seed. Another seed
//! gives another order of events between processes. The same seed gives the same order again.
//!
//! # In a function of a job
//!
//! Rows of the user have a table, a number as the key, and a text. The key is unique.
//!
//! | [`SimTx`] | |
//! |---|---|
//! | [`insert`](SimTx::insert) | fails at once if the key is there ([`Cause::Data`]) |
//! | [`insert_deferred`](SimTx::insert_deferred) | the same, but only [`Store::check`] and the commit fail |
//! | [`upsert`](SimTx::upsert), [`delete`](SimTx::delete), [`get`](SimTx::get) | |
//! | [`fail`](SimTx::fail) | a statement that fails with the chosen [`Cause`]. `let _ = tx.fail(cause).await;` swallows it |
//! | [`isolate`](SimTx::isolate) | has to be the first statement in the transaction, and fails behind a savepoint |
//! | [`commit`](SimTx::commit), [`rollback`](SimTx::rollback) | ends the transaction, which a job must not do (R20) |
//!
//! # In a test
//!
//! [`put`](Sim::put) writes a row before the job begins. [`keys`](Sim::keys) and
//! [`rows`](Sim::rows) are the committed rows in the order of their commits, and
//! [`runs`](Sim::runs), [`starts`](Sim::starts), [`steps`](Sim::steps), [`parts`](Sim::parts),
//! [`leases`](Sim::leases) and [`rejects`](Sim::rejects) are the tables of the engine.
//! [`log`](Sim::log) is everything that happened. It is printed when a test fails.
//!
//! What an operator does goes through [`Store`]: `sim.abandon("import", "1").await`.

use batchwright::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Finished, Fut, Opened, Other, Reject,
    RejectInfo, Room, Rooms, RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId,
    StepInfo, Store, TAKEN_OUT, Take, Totals, Unfinished, VANISHED_LIMIT, Work, WorkInfo, causes,
    failed_call, is_inside, left_in_doubt, noted_file, unknown_state,
};
use batchwright::{BoxError, Error, ErrorKind, Result, Times};
use serde_json::Value;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error as StdError;
use std::fmt::{self, Display};
use std::future::{pending, ready};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};

/// The version of the engine's tables.
const VERSION: i32 = 2;

/// How much was added to them since 0.1.0.
const ADDITIONS: i32 = 1;

/// How many commits a failover can lose at most.
const HISTORY: usize = 32;

/// A database in memory. Cloning it gives another handle to the same one.
#[derive(Clone)]
pub struct Sim {
    db: Arc<Db>,
    /// Who uses this handle, as an index of `State::processes`. 0 is the test itself.
    process: usize,
    /// The point of the process that this call belongs to, for the log.
    point: Option<usize>,
}

struct Db {
    state: Mutex<State>,
    /// A transaction has ended, so its rows are free.
    ended: Notify,
    /// If there can only be so many transactions of functions at the same time.
    rooms: Mutex<Option<Rooms>>,
    has_savepoints: AtomicBool,
    began: Instant,
}

struct State {
    began: Instant,
    /// What is committed.
    tables: Tables,
    /// The tables as they were before each of the last commits.
    history: VecDeque<Tables>,
    commits: u64,
    failovers: usize,
    down_until: Duration,
    /// The transactions that have not ended, by number.
    open: BTreeMap<u64, Open>,
    /// Those that the database has ended by itself, together with their connections.
    lost: BTreeSet<u64>,
    last_tx: u64,
    last_run: i64,
    processes: Vec<Who>,
    /// How many points the processes have come to.
    points: usize,
    sent: Vec<Sent>,
    random: u64,
    /// The owner numbers in the order they came up. The log calls them `o1`, `o2` and so on, so
    /// that two logs can be compared.
    owners: Vec<i64>,
    log: Vec<Line>,
}

struct Line {
    at: Duration,
    /// The process and the point.
    who: String,
    /// The process and what it did.
    what: String,
    /// Nothing came of it, and it will be repeated.
    idle: bool,
}

struct Who {
    name: String,
    life: Life,
}

#[derive(Clone, Copy, PartialEq)]
enum Life {
    Running,
    Frozen(Duration),
    Dead,
}

#[derive(Debug, Clone, Default, PartialEq)]
struct Tables {
    version: Option<i32>,
    additions: i32,
    runs: Vec<Run>,
    starts: Vec<Start>,
    steps: Vec<Step>,
    parts: Vec<Part>,
    leases: Vec<Lease>,
    rejects: Vec<Rejected>,
    works: Vec<Worked>,
    rows: BTreeMap<RowKey, Row>,
}

/// The table and the key.
type RowKey = (String, i64);

/// A row of `batchwright_run`.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)] // The columns of all these tables are explained in docs/tables.md.
pub struct Run {
    pub run: i64,
    pub job: String,
    pub key: String,
    pub round: i32,
    /// `open`, `completed` or `abandoned`.
    pub state: &'static str,
    pub params: Option<Value>,
    pub value: Option<Value>,
    pub created_at: Duration,
    pub ended_at: Option<Duration>,
    /// What was done in it and left out, once it is completed.
    pub totals: Option<Totals>,
    pub unblocked_at: Option<Duration>,
}

/// A row of `batchwright_start`. The times count from the beginning of the test.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Start {
    pub start: i64,
    pub run: i64,
    /// The name of the process, instead of a host.
    pub process: String,
    pub began_at: Duration,
    pub seen_at: Duration,
    /// How long it counts as alive.
    pub until: Duration,
    pub ended_at: Option<Duration>,
    /// Whether somebody wants it to stop.
    pub stop: bool,
    /// `completed`, `stopped`, `failed` or `refused`.
    pub ending: Option<&'static str>,
    pub failure: Option<String>,
}

/// A row of `batchwright_work`.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Worked {
    pub start: i64,
    pub step: String,
    pub run: i64,
    pub began_at: Duration,
    pub seen_at: Duration,
    pub ended_at: Option<Duration>,
    pub ending: Option<&'static str>,
    pub failure: Option<String>,
    pub parts: u64,
    pub counts: Counts,
    pub times: Times,
}

/// A row of `batchwright_step`.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Step {
    pub run: i64,
    pub step: String,
    pub parts: usize,
    pub start: i64,
    pub created_at: Duration,
    /// Why it has failed, if the job has gone on without it.
    pub failure: Option<String>,
    /// The step that this is only another name of.
    pub renamed_to: Option<String>,
}

/// A row of `batchwright_part`.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Part {
    pub run: i64,
    pub step: String,
    pub part: i32,
    pub input: Value,
    pub owner: i64,
    pub seq: i64,
    pub source: Option<Value>,
    pub settings: Option<Value>,
    pub position: Option<Value>,
    pub sending: Option<Value>,
    pub counts: Counts,
    pub output: Option<Value>,
    pub done: bool,
    pub saved_at: Option<Duration>,
}

/// A row of `batchwright_lease`. There is none for a part that is done.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Lease {
    pub run: i64,
    pub step: String,
    pub part: i32,
    pub owner: i64,
    pub start: i64,
    pub until: Duration,
    pub taken: i32,
    pub vanished: i32,
    pub seq: i64,
}

/// A row of `batchwright_reject`.
#[derive(Debug, Clone, PartialEq)]
#[allow(missing_docs)]
pub struct Rejected {
    pub run: i64,
    pub step: String,
    pub part: i32,
    pub position: Value,
    pub kind: &'static str,
    pub reason: String,
    pub item: Option<String>,
    pub created_at: Duration,
}

/// A committed row of the user.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// The table.
    pub table: String,
    /// The key, unique in the table.
    pub key: i64,
    /// The value.
    pub value: String,
    /// The commit that wrote it last. Rows with the same number were written together.
    pub commit: u64,
    /// How many commits wrote it. More than one means that its item took effect more than once.
    pub writes: u32,
    /// The process that wrote it last.
    pub process: String,
    /// Its place among the rows of the same commit.
    order: usize,
}

/// An item that went out through [`Process::deliver`](crate::process::Process::deliver).
#[derive(Debug, Clone, PartialEq)]
pub struct Sent {
    /// The item.
    pub item: i64,
    /// What the engine told the function: whether it may have been sent before.
    pub again: bool,
    /// The process that sent it.
    pub process: String,
}

/// An error of the database. [`Store::cause`] of a [`Sim`] recognizes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimError {
    /// Whose fault it is.
    pub cause: Cause,
    /// What happened.
    pub message: String,
}

impl SimError {
    /// An error with this cause.
    pub fn new(cause: Cause, message: impl Into<String>) -> Self {
        let message = message.into();
        SimError { cause, message }
    }

    fn lost() -> Self {
        SimError::new(Cause::Passing, "the connection was lost")
    }

    fn there(row: &RowKey) -> Self {
        let message = format!("the key {} of {} is there already", row.1, row.0);
        SimError::new(Cause::Data, message)
    }
}

impl Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({:?})", self.message, self.cause)
    }
}

impl StdError for SimError {}

/// A transaction that has not ended.
struct Open {
    process: usize,
    /// What it did to rows of the user, in order. `None` deletes the row.
    writes: Vec<(RowKey, Option<String>)>,
    /// New rows whose key is looked at when the transaction ends.
    deferred: Vec<(RowKey, String)>,
    /// What the engine saves with it.
    save: Option<(Claim, Save)>,
    locks: BTreeSet<Lock>,
    waits_for: Option<u64>,
    /// A statement has failed, so nothing else works any more.
    spoiled: bool,
    savepoint: Option<Savepoint>,
    in_flight: bool,
    /// How long it may be silent.
    lease: Duration,
    heard: Duration,
}

/// What a transaction had done when its savepoint was set.
#[derive(Clone)]
struct Savepoint {
    writes: usize,
    deferred: Vec<(RowKey, String)>,
    locks: BTreeSet<Lock>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Lock {
    Row(RowKey),
    Part(i64, String, i32),
}

impl Lock {
    fn part(claim: &Claim) -> Self {
        Lock::Part(claim.at.run, claim.at.step.to_string(), claim.part)
    }
}

/// What a commit does after everything about it was found right.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Flight {
    pub secs: u64,
    pub lands: bool,
    pub error: bool,
}

thread_local! {
    /// Whether the databases that are made on this thread have none.
    static WITHOUT_SAVEPOINTS: Cell<bool> = const { Cell::new(false) };
}

/// Runs a test once more, with databases that have no savepoints, as MongoDB has none.
pub fn without_savepoints(test: fn()) {
    struct Back;
    impl Drop for Back {
        fn drop(&mut self) {
            WITHOUT_SAVEPOINTS.set(false);
        }
    }
    WITHOUT_SAVEPOINTS.set(true);
    let _back = Back;
    test();
}

/// Panics if the text of a file has a test of R21 that is not among these. Those that have savepoints in their name are left out.
pub fn has_every_test_of_r21(file: &str, tests: &[&str]) {
    let names = file.split("fn ").skip(1).filter_map(|rest| {
        let (name, _) = rest.split_once('(')?;
        let is_wanted = name.starts_with("r21_") && !name.contains("savepoint");
        is_wanted.then_some(name)
    });
    let missing: Vec<_> = names.filter(|name| !tests.contains(name)).collect();
    assert!(missing.is_empty(), "only run with savepoints: {missing:?}");
}

/// Makes a test of each of these tests in the module around, with databases that have no savepoints. They are called
/// `without_savepoints::r21_..` in a module of that name. With the name of the file, every test of R21 in there has to be among them.
///
/// ```
/// # mod tests {
/// # fn r21_a_bad_item_is_set_aside() {}
/// mod without_savepoints {
///     batchwright_testkit::without_savepoints! { r21_a_bad_item_is_set_aside }
/// }
/// # }
/// ```
#[macro_export]
macro_rules! without_savepoints {
    ($file:literal: $($test:ident)*) => {
        $crate::without_savepoints! { $($test)* }

        #[test]
        fn every_test_of_r21_is_here_as_well() {
            $crate::sim::has_every_test_of_r21(include_str!($file), &[$(stringify!($test)),*]);
        }
    };
    ($($test:ident)*) => {
        $(
            #[test]
            fn $test() {
                $crate::sim::without_savepoints(super::$test);
            }
        )*
    };
}

impl Sim {
    /// An empty database with the tables of the engine. The seed decides how long the calls take.
    pub fn new(seed: u64) -> Self {
        let began = Instant::now();
        let state = State {
            began,
            tables: Tables {
                version: Some(VERSION),
                additions: ADDITIONS,
                ..Tables::default()
            },
            history: VecDeque::new(),
            commits: 0,
            failovers: 0,
            down_until: Duration::ZERO,
            open: BTreeMap::new(),
            lost: BTreeSet::new(),
            last_tx: 0,
            last_run: 0,
            processes: vec![Who {
                name: "test".into(),
                life: Life::Running,
            }],
            points: 0,
            sent: vec![],
            random: seed,
            owners: vec![],
            log: vec![],
        };
        let db = Db {
            state: Mutex::new(state),
            ended: Notify::new(),
            rooms: Mutex::default(),
            has_savepoints: AtomicBool::new(!WITHOUT_SAVEPOINTS.get()),
            began,
        };
        Sim {
            db: Arc::new(db),
            process: 0,
            point: None,
        }
    }

    /// Writes a row, before the job begins or beside it. No failover loses it, or anything that was
    /// committed before it.
    pub fn put(&self, table: &str, key: i64, value: impl Display) {
        let mut s = self.state();
        let id = s.begin(self.process, Duration::MAX);
        s.write(id, (table.into(), key), Some(value.to_string()));
        s.log(self, format!("put {table} {key}"));
        s.apply(id);
        s.history.clear();
    }

    /// The committed rows of a table in the order of their commits, and within a commit in the
    /// order they were written.
    pub fn rows(&self, table: &str) -> Vec<Row> {
        let s = self.state();
        let rows = s.tables.rows.values().filter(|row| row.table == table);
        let mut rows: Vec<Row> = rows.cloned().collect();
        rows.sort_by_key(|row| (row.commit, row.order));
        rows
    }

    /// The keys of [`rows`](Self::rows), in the same order.
    pub fn keys(&self, table: &str) -> Vec<i64> {
        self.rows(table).iter().map(|row| row.key).collect()
    }

    /// The runs, in the order they were made. The last round of a run is the one that counts.
    pub fn runs(&self) -> Vec<Run> {
        self.state().tables.runs.clone()
    }

    /// The starts, in the order they began.
    pub fn starts(&self) -> Vec<Start> {
        self.state().tables.starts.clone()
    }

    /// The steps, in the order they were begun.
    pub fn steps(&self) -> Vec<Step> {
        self.state().tables.steps.clone()
    }

    /// The parts, in the order they were made.
    pub fn parts(&self) -> Vec<Part> {
        self.state().tables.parts.clone()
    }

    /// The leases of the parts that are not done.
    pub fn leases(&self) -> Vec<Lease> {
        self.state().tables.leases.clone()
    }

    /// The items that were set aside, in the order of their commits.
    pub fn rejects(&self) -> Vec<Rejected> {
        self.state().tables.rejects.clone()
    }

    /// What each start has written down about its steps.
    pub fn works(&self) -> Vec<Worked> {
        self.state().tables.works.clone()
    }

    /// Whether there is a run, and the last round of every run is completed.
    pub fn completed(&self) -> bool {
        let runs = self.runs();
        let open = |run: &Run| {
            let newer = |r: &Run| (&r.job, &r.key) == (&run.job, &run.key) && r.round > run.round;
            run.state != "completed" && !runs.iter().any(newer)
        };
        !runs.is_empty() && !runs.iter().any(open)
    }

    /// The items that went out through [`Process::deliver`](crate::process::Process::deliver), in
    /// order. They are outside of the database, so a failover does not change them.
    pub fn sent(&self) -> Vec<Sent> {
        self.state().sent.clone()
    }

    /// The time since the database was made.
    pub fn elapsed(&self) -> Duration {
        self.db.began.elapsed()
    }

    /// The commits so far: chunks, but also every `take`, `beat` and so on that changed something.
    /// A start that changes nothing does not add any.
    pub fn commits(&self) -> u64 {
        self.state().commits
    }

    /// Changes the version of the engine's tables. `None` stands for no tables at all (R6).
    pub fn set_version(&self, version: Option<i32>) {
        self.state().tables.version = version;
    }

    /// Changes how much was added to the engine's tables since 0.1.0.
    pub fn set_additions(&self, additions: i32) {
        self.state().tables.additions = additions;
    }

    /// How much was added to them.
    pub fn additions(&self) -> i32 {
        self.state().tables.additions
    }

    /// Puts the tables of 0.1.0 in the place of these, without any rows.
    pub fn make_older(&self) {
        self.state().tables = Tables {
            version: Some(VERSION),
            ..Tables::default()
        };
    }

    /// Makes the engine's tables, or adds what is missing in them, as a program does before its first start.
    pub fn prepare(&self) -> Result<(), Error> {
        let mut s = self.state();
        if s.tables.version.is_none_or(|version| version == VERSION) {
            s.tables.version = Some(VERSION);
            s.tables.additions = s.tables.additions.max(ADDITIONS);
        }
        s.version()
    }

    /// Takes away what 0.1.0 does not write into a run that it completes.
    pub fn forget_totals(&self, run: i64) {
        let mut s = self.state();
        let mut runs = s.tables.runs.iter_mut();
        if let Some(run) = runs.find(|r| r.run == run) {
            run.totals = None;
        }
    }

    /// Gives a run a state that only a newer version of the crate knows.
    pub fn set_state(&self, run: i64, state: &'static str) {
        let mut s = self.state();
        let mut runs = s.tables.runs.iter_mut();
        if let Some(run) = runs.find(|r| r.run == run) {
            run.state = state;
        }
    }

    /// From now on there can be so many transactions of functions at the same time, in all processes together (R15).
    pub fn set_rooms(&self, rooms: usize) {
        let mut all = self.db.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        *all = Some(Rooms::new(rooms));
    }

    /// Whether a transaction can go back to a savepoint. It can unless somebody says something else (R21).
    pub fn set_savepoints(&self, has_savepoints: bool) {
        self.db.has_savepoints.store(has_savepoints, Relaxed);
    }

    /// A replica that was behind takes over: the last commits are lost, at most 32, and so is
    /// everything that was open or in flight.
    pub fn failover(&self, commits: usize) {
        let mut s = self.state();
        s.lose(|_| true);
        s.failovers += 1;
        let keep = s.history.len().saturating_sub(commits);
        let then = s.history.drain(keep..).next();
        s.tables = then.unwrap_or_else(|| s.tables.clone());
        s.log(
            self,
            format!("FAILOVER, the last {commits} commits are lost"),
        );
        drop(s);
        self.db.ended.notify_waiters();
    }

    /// The database cannot be reached from now on, for this many seconds. Open transactions are
    /// lost, and every call fails with [`Cause::Passing`].
    pub fn outage(&self, secs: u64) {
        let mut s = self.state();
        s.lose(|tx| !tx.in_flight);
        s.down_until = s.now() + Duration::from_secs(secs);
        s.log(self, format!("OUTAGE for {secs} s"));
        drop(s);
        self.db.ended.notify_waiters();
    }

    /// Whether the database cannot be reached at the moment.
    pub fn is_away(&self) -> bool {
        let s = self.state();
        s.now() < s.down_until
    }

    /// Writes a line of the test into the log.
    pub fn note(&self, text: impl Into<String>) {
        self.state().log(self, text.into());
    }

    /// Everything that happened: the time, the process, the number of the point, and what it was.
    /// Calls that are repeated because nothing came of them are only shown once in a row.
    pub fn log(&self) -> String {
        self.state().show()
    }

    /// How often there was a failover.
    pub(crate) fn failovers(&self) -> usize {
        self.state().failovers
    }

    /// The handle for a new process.
    pub(crate) fn join(&self, name: &str) -> Sim {
        let mut s = self.state();
        s.processes.push(Who {
            name: name.into(),
            life: Life::Running,
        });
        let process = s.processes.len() - 1;
        let db = Arc::clone(&self.db);
        let point = None;
        Sim { db, process, point }
    }

    /// A number that no other process on this database has.
    pub(crate) fn number(&self) -> u64 {
        self.process as u64
    }

    /// The handle for a call that is the point with this number.
    pub(crate) fn at(&self, point: usize) -> Sim {
        let point = Some(point);
        Sim {
            point,
            ..self.clone()
        }
    }

    /// The place of a new point among those of all processes.
    pub(crate) fn next_order(&self) -> usize {
        let mut s = self.state();
        s.points += 1;
        s.points
    }

    /// The number of the point that this handle belongs to.
    pub(crate) fn point(&self) -> Option<usize> {
        self.point
    }

    /// Ends this process. What it has in flight goes its way, and its leases stay.
    pub(crate) fn kill(&self) {
        let mut s = self.state();
        s.processes[self.process].life = Life::Dead;
        s.open
            .retain(|_, tx| tx.process != self.process || tx.in_flight);
        s.log(self, "KILLED".into());
        drop(s);
        self.db.ended.notify_waiters();
    }

    pub(crate) fn is_dead(&self) -> bool {
        self.state().processes[self.process].life == Life::Dead
    }

    pub(crate) fn freeze(&self, secs: u64) {
        let mut s = self.state();
        let until = s.now() + Duration::from_secs(secs);
        s.processes[self.process].life = Life::Frozen(until);
        s.log(self, format!("FROZEN for {secs} s"));
    }

    /// Until when this process is frozen, if it is.
    pub(crate) fn frozen(&self) -> Option<Instant> {
        let s = self.state();
        match s.processes[self.process].life {
            Life::Frozen(until) if until > s.now() => Some(self.db.began + until),
            _ => None,
        }
    }

    pub(crate) fn deliver(&self, items: &[i64], again: bool) {
        let mut s = self.state();
        let process = s.processes[self.process].name.clone();
        s.sent.extend(items.iter().map(|&item| Sent {
            item,
            again,
            process: process.clone(),
        }));
        let told = if again { " again" } else { "" };
        s.log(self, format!("deliver{told} {items:?}"));
    }

    /// Returns at once for a process that runs, later for one that is frozen, and never for one
    /// that is dead.
    pub(crate) async fn awake(&self) {
        while let Some(until) = self.frozen() {
            sleep_until(until).await;
        }
        if self.is_dead() {
            pending::<()>().await;
        }
    }

    /// The way to the database or back.
    pub(crate) async fn travel(&self) {
        let pause = self.state().random(4);
        if pause > 0 {
            sleep(Duration::from_millis(pause)).await;
        }
        self.awake().await;
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // After a panic the log is still worth reading.
        let mut state = self.db.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.end_silent();
        state
    }

    /// What an operator asks for, and a start as well.
    async fn reads<T>(
        &self,
        what: String,
        read: impl Fn(&mut State) -> T,
        show: impl Fn(&T) -> String,
    ) -> Result<T, Error> {
        self.state().version()?;
        let name = format!("read {what}");
        let answer = self.call(what, |s| Ok(read(s)), |_, answer| show(answer));
        answer.await.map_err(|e| {
            let cause = self.cause(&*e);
            failed_call(&name, e, cause, |_| None)
        })
    }

    /// One call to the database. The effect takes place at one instant.
    async fn call<T>(
        &self,
        what: String,
        effect: impl FnOnce(&mut State) -> Result<T>,
        show: impl FnOnce(&mut State, &T) -> String,
    ) -> Result<T> {
        self.travel().await;
        let result = {
            let mut s = self.state();
            let result = s.reach().map_err(Into::into).and_then(|()| effect(&mut s));
            let outcome = match &result {
                Ok(value) => show(&mut s, value),
                Err(error) => format!("error: {error}"),
            };
            s.log(self, format!("{what} -> {outcome}"));
            result
        };
        self.travel().await;
        result
    }

    /// Asks again whenever a transaction has ended, until `attempt` has an answer. While it has
    /// none, it says when the transaction it waits for will be ended by the database.
    async fn when_free<T>(&self, mut attempt: impl FnMut(&mut State) -> Result<T, Duration>) -> T {
        loop {
            let ended = self.db.ended.notified();
            let until = match attempt(&mut self.state()) {
                Ok(answer) => return answer,
                Err(until) => until,
            };
            let _ = timeout_at(self.db.began + until, ended).await;
        }
    }

    async fn lock(&self, id: u64, lock: Lock) -> Result<(), SimError> {
        self.when_free(|s| s.try_lock(id, &lock)).await
    }

    /// Without a number the function of the job has ended the transaction.
    async fn about_a_savepoint(
        &self,
        what: &str,
        id: Option<u64>,
        work: impl FnOnce(&mut State, u64) -> Result<(), CommitError>,
    ) -> Result<(), CommitError> {
        self.travel().await;
        let answer = match id {
            _ if !self.has_savepoints() => {
                let missing = SimError::new(Cause::Other, "this database has no savepoints");
                Err(CommitError::Refused(missing.into()))
            }
            None => Err(CommitError::Ended),
            Some(id) => work(&mut self.state(), id),
        };
        // What was locked since then is free.
        self.db.ended.notify_waiters();
        let outcome = match &answer {
            Ok(()) => "ok".into(),
            Err(CommitError::Refused(e) | CommitError::Unknown(e)) => format!("error: {e}"),
            Err(error) => format!("{error:?}"),
        };
        self.note(format!("{what} -> {outcome}"));
        self.travel().await;
        answer
    }

    /// Looks at the keys of the rows that were inserted as deferred.
    async fn constraints(&self, id: u64) -> Result<(), SimError> {
        loop {
            let next = self.state().usable(id)?.deferred.first().cloned();
            let Some((row, value)) = next else {
                return Ok(());
            };
            self.lock(id, Lock::Row(row.clone())).await?;
            let mut s = self.state();
            if s.see(id, &row).is_some() {
                s.usable(id)?.spoiled = true;
                return Err(SimError::there(&row));
            }
            s.usable(id)?.deferred.remove(0);
            s.write(id, row, Some(value));
        }
    }

    /// Everything about a commit that can still be refused. After this it only has to be applied.
    async fn save(&self, tx: &SimTx, claim: &Claim, save: &Save) -> Result<(), CommitError> {
        if tx.ended {
            return Err(CommitError::Ended);
        }
        let refused = |error: SimError| CommitError::Refused(error.into());
        self.lock(tx.id, Lock::part(claim)).await.map_err(refused)?;
        if !self.state().is_next(claim, save) {
            return Err(CommitError::NotOwner);
        }
        self.constraints(tx.id).await.map_err(refused)?;
        let mut s = self.state();
        if let Some(inside) = &save.inside {
            let (within, begun) = (&inside.within, &inside.begun);
            let undone = s.tables.undone_or_gone(claim.at.run, within, begun);
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        s.usable(tx.id).map_err(refused)?.save = Some((claim.clone(), save.clone()));
        Ok(())
    }

    /// [`Store::commit`], which can stay in flight.
    pub(crate) async fn commit_in(
        &self,
        tx: SimTx,
        claim: &Claim,
        save: &Save,
        flight: Option<Flight>,
    ) -> Result<(), CommitError> {
        self.travel().await;
        let result = self.save(&tx, claim, save).await;
        let id = tx.id;
        {
            let mut s = self.state();
            let outcome = match (&result, flight) {
                (Ok(()), None) => "saved".into(),
                (Ok(()), Some(_)) => "in flight".into(),
                (Err(CommitError::Refused(error)), _) => format!("refused: {error}"),
                (Err(error), _) => format!("{error:?}"),
            };
            let what = format!("commit {}, {}", s.part_name(claim), show_save(save));
            s.log(self, format!("{what} -> {outcome}"));
            match (&result, flight) {
                (Ok(()), None) => s.apply(id),
                (Ok(()), Some(_)) => {
                    s.open.entry(id).and_modify(|tx| tx.in_flight = true);
                }
                (Err(_), _) => {
                    s.open.remove(&id);
                }
            }
        }
        self.db.ended.notify_waiters();
        result?;
        if let Some(flight) = flight {
            tokio::spawn(self.clone().land(id, flight));
            if !flight.error {
                pending::<()>().await;
            }
            return Err(CommitError::Unknown(SimError::lost().into()));
        }
        self.travel().await;
        Ok(())
    }

    /// The end of a commit in flight. It does not need the process any more.
    async fn land(self, id: u64, flight: Flight) {
        sleep(Duration::from_secs(flight.secs)).await;
        let mut s = self.state();
        if flight.lands {
            s.log(&self, "the commit in flight takes effect".into());
            s.apply(id);
        } else {
            s.log(&self, "the commit in flight is lost".into());
            s.open.remove(&id);
        }
        drop(s);
        self.db.ended.notify_waiters();
    }
}

/// Prints the log when a test fails.
impl Drop for Db {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
            eprintln!("What happened:\n{}", state.show());
        }
    }
}

impl Open {
    /// When the database ends it if nothing is heard of it.
    fn until(&self, now: Duration) -> Duration {
        if self.in_flight || self.waits_for.is_some() {
            return now + Duration::from_secs(60);
        }
        self.heard.saturating_add(self.lease)
    }
}

impl Tables {
    fn is_open(&self, run: i64) -> bool {
        self.runs.iter().any(|r| r.run == run && r.state == "open")
    }

    /// The highest round of a run.
    fn latest(&mut self, job: &str, key: &str) -> Option<&mut Run> {
        let rounds = self
            .runs
            .iter_mut()
            .filter(|r| r.job == job && r.key == key);
        rounds.max_by_key(|r| r.round)
    }

    /// The same for an operator, to whom a run that is not there is an error.
    fn known(&mut self, job: &str, key: &str) -> Result<&mut Run, Error> {
        let missing = || misuse(format!("there is no run `{key}` of `{job}`"));
        let run = self.latest(job, key).ok_or_else(missing)?;
        match run.state {
            "open" | "completed" | "abandoned" => Ok(run),
            other => Err(unknown_state(other)),
        }
    }

    fn part(&mut self, run: i64, step: &str, part: i32) -> Option<&mut Part> {
        let mut parts = self.parts.iter_mut();
        parts.find(|p| p.run == run && p.step == step && p.part == part)
    }

    /// Whether the run knows the start, and it has not ended.
    fn is_at_work(&self, run: i64, start: i64) -> bool {
        let mut starts = self.starts.iter();
        starts.any(|s| (s.run, s.start) == (run, start) && s.ended_at.is_none())
    }

    fn has_step(&self, run: i64, step: &str) -> bool {
        let mut steps = self.steps.iter();
        steps.any(|s| s.run == run && s.step == step)
    }

    /// A part has a lease as long as it is not done.
    fn is_undone(&self, run: i64, step: &str) -> bool {
        let mut leases = self.leases.iter();
        leases.any(|l| l.run == run && l.step == step)
    }

    /// The steps that are not done, of those whose name begins with `within`.
    fn undone<'a>(&'a self, run: i64, within: &'a str) -> impl Iterator<Item = &'a str> {
        let steps = self.steps.iter().filter(move |s| s.run == run);
        let names = steps.map(|s| s.step.as_str());
        names.filter(move |step| step.starts_with(within) && self.is_undone(run, step))
    }

    /// Ends a step without a result, with those inside of it that are not done (R4). Nothing changes if that is not possible.
    fn end_step(
        &mut self,
        run: i64,
        step: &str,
        failure: &str,
        now: Duration,
    ) -> Result<(), Error> {
        let is_its = |r: i64, name: &str| r == run && is_in(name, step);
        for part in &self.parts {
            if let Some(note) = part
                .sending
                .as_ref()
                .filter(|_| is_its(part.run, &part.step) && !part.done)
            {
                left_in_doubt(note)?;
            }
        }
        let undone = self.leases.iter().filter(|l| is_its(l.run, &l.step));
        let undone: BTreeSet<_> = undone.map(|l| l.step.clone()).collect();
        let steps = self.steps.iter_mut();
        for row in steps.filter(|s| s.run == run && undone.contains(&s.step)) {
            row.failure = Some(failure.to_owned());
        }
        let parts = self.parts.iter_mut();
        for part in parts.filter(|p| is_its(p.run, &p.step) && !p.done) {
            (part.owner, part.done) = (0, true);
            let left = part.sending.take();
            let left = left.map_or(Ok(vec![]), |note| left_in_doubt(&note))?;
            part.counts.in_doubt += left.len() as u64;
            let left = left.into_iter();
            self.rejects
                .extend(left.map(|reject| rejected(run, &part.step, part.part, reject, now)));
        }
        self.leases.retain(|l| !is_its(l.run, &l.step));
        Ok(())
    }

    /// The counts of a run, and how many of its steps were left out. Those that have set something aside inside of a part are not in the
    /// counts of the step at the top if the job goes on without that one.
    fn totals(&self, run: i64) -> Totals {
        let mut counts = Counts::default();
        let at_the_top = self
            .parts
            .iter()
            .filter(|p| p.run == run && !p.step.contains(" > "));
        at_the_top.for_each(|part| counts += part.counts);
        let rejects = || self.rejects.iter().filter(|r| r.run == run);
        counts.in_doubt = rejects().filter(|r| r.kind == "doubt").count() as u64;
        counts.rejected = rejects().count() as u64 - counts.in_doubt;
        let steps = self.steps.iter().filter(|s| s.run == run);
        let left_out = steps.filter(|s| s.failure.is_some()).count() as u64;
        Totals { counts, left_out }
    }

    /// The same for one that is completed. It has its numbers, unless an older version has done that.
    fn totals_of(&self, run: i64) -> Totals {
        let run = self.runs.iter().find(|r| r.run == run);
        run.map_or_else(Totals::default, |run| {
            run.totals.unwrap_or_else(|| self.totals(run.run))
        })
    }

    /// Whether the run knows a step by one of its older names (R8).
    fn is_known(&self, run: i64, step: &str, formerly: &[String]) -> bool {
        let its = |s: &&Step| s.run == run && formerly.contains(&s.step);
        let mut its = self.steps.iter().filter(its);
        its.any(|old| match &old.renamed_to {
            Some(its) => its != step && !formerly.contains(its),
            None => true,
        })
    }

    /// Makes the older names of a step into other names for it.
    fn take_names(&mut self, step: &Step, formerly: &[String]) {
        for name in formerly {
            if !self.has_step(step.run, name) {
                self.steps.push(Step {
                    step: name.clone(),
                    parts: 0,
                    failure: None,
                    renamed_to: Some(step.step.clone()),
                    ..step.clone()
                });
            }
        }
    }

    /// Whether there is a step that the run calls like this.
    fn is_there(&self, run: i64, step: &str) -> bool {
        let its = |s: &Step| s.run == run && s.step == step;
        let mut steps = self.steps.iter();
        steps.any(|s| its(s) && s.renamed_to.is_none())
    }

    /// Those of these steps that are not done, or not there (R12).
    fn not_done(&self, run: i64, steps: &[String]) -> Vec<String> {
        let is_done = |step: &&String| self.is_there(run, step) && !self.is_undone(run, step);
        steps.iter().filter(|s| !is_done(s)).cloned().collect()
    }

    /// The same, and after them those of `begun` that are not there (R4).
    fn undone_or_gone(&self, run: i64, within: &str, begun: &[String]) -> Vec<String> {
        let gone = begun.iter().map(String::as_str);
        let gone = gone.filter(|step| !self.is_there(run, step));
        let all = self.undone(run, within).chain(gone);
        all.map(Into::into).collect()
    }

    /// How often something was saved for a part and the steps inside of it.
    fn saves(&self, run: i64, step: &str, part: i32) -> i64 {
        let within = format!("{step}[{part}] > ");
        let own = |p: &&Part| p.step == step && p.part == part || p.step.starts_with(&within);
        let parts = self.parts.iter().filter(|p| p.run == run);
        parts.filter(own).map(|p| p.seq).sum()
    }

    fn save(&mut self, claim: &Claim, save: Save, now: Duration) {
        let (run, step) = (claim.at.run, &*claim.at.step);
        let Some(part) = self.part(run, step, claim.part) else {
            return;
        };
        let kept = |value: Option<Value>| value.as_ref().map(kept);
        part.seq = save.seq;
        part.position = kept(save.position).or(part.position.take());
        part.source = kept(save.source).or(part.source.take());
        part.settings = kept(save.settings).or(part.settings.take());
        part.sending = kept(save.sending);
        part.counts += save.counts;
        part.output = kept(save.output).or(part.output.take());
        part.done = save.done;
        part.saved_at = Some(now);
        if save.done {
            self.leases
                .retain(|l| (l.run, &*l.step, l.part) != (run, step, claim.part));
        }
        let rejects = save.rejects.into_iter();
        self.rejects
            .extend(rejects.map(|reject| rejected(run, step, claim.part, reject, now)));
    }
}

fn rejected(run: i64, step: &str, part: i32, reject: Reject, created_at: Duration) -> Rejected {
    Rejected {
        run,
        step: step.into(),
        part,
        position: kept(&reject.position),
        kind: reject.kind,
        reason: reject.reason,
        item: reject.item,
        created_at,
    }
}

/// Whether this is the step itself, or one inside of its parts.
fn is_in(name: &str, step: &str) -> bool {
    name == step || is_inside(name, step)
}

impl Lease {
    /// How many owners in a row vanished without having saved anything, for one that takes the
    /// part now (R13). `saved` counts what was saved for the part and inside of it.
    fn vanished_for(&self, owner: i64, saved: i64) -> i32 {
        match self.owner {
            _ if saved > self.seq => 0,
            last if last == 0 || last == owner => self.vanished,
            _ => self.vanished + 1,
        }
    }
}

impl State {
    fn now(&self) -> Duration {
        self.began.elapsed()
    }

    /// A number below `limit`, by the method known as splitmix64.
    fn random(&mut self, limit: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let z = self.random;
        let z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }

    fn log(&mut self, who: &Sim, what: String) {
        let at = self.now();
        let name = &self.processes[who.process].name;
        let point = who.point.map(|n| format!("#{n}")).unwrap_or_default();
        let who = format!("{name:<5} {point:<5}");
        self.log.push(Line {
            at,
            idle: what.ends_with("-> Wait")
                || what.ends_with("-> none lost")
                || self.reach().is_err(),
            what: format!("{name} {what}"),
            who,
        });
    }

    fn show(&self) -> String {
        let mut text = String::new();
        let (mut shown, mut more) = (BTreeSet::new(), 0);
        for line in &self.log {
            if line.idle && !shown.insert(&line.what) {
                more += 1;
                continue;
            }
            if !line.idle {
                shown.clear();
            }
            if more > 0 {
                text += &format!("{:>24} and {more} more like these\n", "");
                more = 0;
            }
            let (at, what) = (line.at.as_secs_f64(), line.what.split_once(' '));
            let what = what.map_or("", |(_, what)| what);
            text += &format!("{at:>10.3}s {} {what}\n", line.who);
        }
        text
    }

    /// The name of an owner number in the log.
    fn owner_name(&mut self, owner: i64) -> String {
        let known = self.owners.iter().position(|o| *o == owner);
        let index = known.unwrap_or_else(|| {
            self.owners.push(owner);
            self.owners.len() - 1
        });
        format!("o{}", index + 1)
    }

    fn owner_names(&mut self, owners: impl Iterator<Item = i64>) -> String {
        let names: Vec<String> = owners.map(|owner| self.owner_name(owner)).collect();
        format!("[{}]", names.join(", "))
    }

    fn part_name(&mut self, claim: &Claim) -> String {
        let owner = self.owner_name(claim.owner);
        format!("{}[{}] by {owner}", claim.at.step, claim.part)
    }

    fn reach(&self) -> Result<(), SimError> {
        if self.now() < self.down_until {
            let message = "the database cannot be reached";
            return Err(SimError::new(Cause::Passing, message));
        }
        Ok(())
    }

    /// Changes the tables in one commit, which a failover can take back. If nothing is another
    /// than before, there was no commit.
    fn change<T>(&mut self, work: impl FnOnce(&mut Tables) -> T) -> T {
        let before = self.tables.clone();
        let result = work(&mut self.tables);
        if self.tables != before {
            self.commits += 1;
            self.history.push_back(before);
            if self.history.len() > HISTORY {
                self.history.pop_front();
            }
        }
        result
    }

    fn begin(&mut self, process: usize, lease: Duration) -> u64 {
        self.last_tx += 1;
        let open = Open {
            process,
            writes: vec![],
            deferred: vec![],
            save: None,
            locks: BTreeSet::new(),
            waits_for: None,
            spoiled: false,
            savepoint: None,
            in_flight: false,
            lease,
            heard: self.now(),
        };
        self.open.insert(self.last_tx, open);
        self.last_tx
    }

    /// Ends the transactions of which nothing was heard for too long.
    fn end_silent(&mut self) {
        let now = self.now();
        self.lose(|tx| tx.until(now) <= now);
    }

    fn lose(&mut self, which: impl Fn(&Open) -> bool) {
        let lost = self.open.extract_if(.., |_, tx| which(tx));
        self.lost.extend(lost.map(|(id, _)| id));
    }

    /// Whether there is an answer on the connection of a transaction, even if it is that it has failed.
    fn answers(&mut self, id: u64) -> Result<(), SimError> {
        self.reach()?;
        let there = self.open.contains_key(&id);
        there.then_some(()).ok_or_else(SimError::lost)
    }

    /// The transaction, if a statement can still work in it.
    fn usable(&mut self, id: u64) -> Result<&mut Open, SimError> {
        self.reach()?;
        let now = self.now();
        let tx = self.open.get_mut(&id).ok_or_else(SimError::lost)?;
        if tx.spoiled {
            let message = "the transaction has failed, and everything after that is refused";
            return Err(SimError::new(Cause::Other, message));
        }
        tx.heard = now;
        Ok(tx)
    }

    fn set_savepoint(&mut self, id: u64) -> Result<(), CommitError> {
        let unknown = |e: SimError| CommitError::Unknown(e.into());
        self.answers(id).map_err(unknown)?;
        let tx = self.usable(id);
        let tx = tx.map_err(|e| CommitError::Refused(e.into()))?;
        tx.savepoint = Some(Savepoint {
            writes: tx.writes.len(),
            deferred: tx.deferred.clone(),
            locks: tx.locks.clone(),
        });
        Ok(())
    }

    fn back_to_savepoint(&mut self, id: u64, claim: &Claim) -> Result<(), CommitError> {
        let unknown = |e: SimError| CommitError::Unknown(e.into());
        self.answers(id).map_err(unknown)?;
        let now = self.now();
        let tx = self.open.get_mut(&id).expect("it has answered");
        let Some(savepoint) = tx.savepoint.clone() else {
            let missing = SimError::new(Cause::Other, "there is no savepoint");
            return Err(CommitError::Refused(missing.into()));
        };
        tx.writes.truncate(savepoint.writes);
        (tx.deferred, tx.locks) = (savepoint.deferred, savepoint.locks);
        (tx.spoiled, tx.waits_for, tx.heard) = (false, None, now);
        match self.is_owner(claim) {
            true => Ok(()),
            false => Err(CommitError::NotOwner),
        }
    }

    fn holder(&self, lock: &Lock) -> Option<u64> {
        let mut open = self.open.iter();
        open.find_map(|(id, tx)| tx.locks.contains(lock).then_some(*id))
    }

    /// Gives the row to the transaction, or says until when somebody else has it at most.
    fn try_lock(&mut self, id: u64, lock: &Lock) -> Result<Result<(), SimError>, Duration> {
        let now = self.now();
        if let Err(error) = self.usable(id) {
            return Ok(Err(error));
        }
        let holder = self.holder(lock).filter(|other| *other != id);
        let mut next = holder;
        while let Some(other) = next {
            if other == id {
                self.open.entry(id).and_modify(|tx| tx.spoiled = true);
                return Ok(Err(SimError::new(Cause::Passing, "a deadlock")));
            }
            next = self.open.get(&other).and_then(|tx| tx.waits_for);
        }
        let until = holder.map(|other| self.open[&other].until(now));
        self.open.entry(id).and_modify(|tx| {
            tx.waits_for = holder;
            if holder.is_none() {
                tx.locks.insert(lock.clone());
            }
        });
        until.map_or(Ok(Ok(())), Err)
    }

    /// The value of a row as the transaction sees it.
    fn see(&self, id: u64, row: &RowKey) -> Option<String> {
        let own = self.open.get(&id).and_then(|tx| {
            let mut writes = tx.writes.iter().rev();
            writes.find_map(|(key, value)| (key == row).then(|| value.clone()))
        });
        own.unwrap_or_else(|| Some(self.tables.rows.get(row)?.value.clone()))
    }

    fn write(&mut self, id: u64, row: RowKey, value: Option<String>) {
        let tx = self.open.entry(id);
        tx.and_modify(|tx| tx.writes.push((row, value)));
    }

    /// Commits a transaction. One that is gone, by a failover for example, stays gone.
    fn apply(&mut self, id: u64) {
        let Some(tx) = self.open.remove(&id) else {
            return;
        };
        let (now, commit) = (self.now(), self.commits + 1);
        let process = self.processes[tx.process].name.clone();
        self.change(|tables| {
            for (order, (key, value)) in tx.writes.into_iter().enumerate() {
                let Some(value) = value else {
                    tables.rows.remove(&key);
                    continue;
                };
                let before = tables.rows.get(&key);
                let writes = before.map_or(1, |row| row.writes + u32::from(row.commit != commit));
                let row = Row {
                    table: key.0.clone(),
                    key: key.1,
                    value,
                    commit,
                    writes,
                    process: process.clone(),
                    order,
                };
                tables.rows.insert(key, row);
            }
            if let Some((claim, save)) = tx.save {
                tables.save(&claim, save, now);
            }
        });
    }

    /// Whether the owner still has the part, and the save is the one after the last (R12).
    fn is_next(&mut self, claim: &Claim, save: &Save) -> bool {
        let part = self.tables.part(claim.at.run, &claim.at.step, claim.part);
        part.is_some_and(|p| p.owner == claim.owner && p.seq + 1 == save.seq)
    }

    fn is_owner(&mut self, claim: &Claim) -> bool {
        let part = self.tables.part(claim.at.run, &claim.at.step, claim.part);
        part.is_some_and(|p| p.owner == claim.owner)
    }

    /// The same for a call that is not made by the engine, also while the database cannot be reached.
    fn answers_an_operator(&self) -> Result<(), Error> {
        let away = |e| {
            failed_call(
                "ask the database",
                Box::new(e),
                Some(Cause::Passing),
                |_| None,
            )
        };
        self.reach().map_err(away)?;
        self.version()
    }

    /// Refuses tables that this version does not know, and those in which something is missing (R6).
    fn version(&self) -> Result<(), Error> {
        let what = match self.tables.version {
            Some(VERSION) if self.tables.additions >= ADDITIONS => return Ok(()),
            Some(VERSION) => "the tables do not have everything. Call `prepare`".into(),
            None => "there are no tables".into(),
            Some(other) => format!("the tables have version {other}, not {VERSION}"),
        };
        Err(Error::new(ErrorKind::Tables, what))
    }

    fn open_run(
        &mut self,
        job: &str,
        key: &str,
        params: &Value,
        (start, lease, alone): (i64, Duration, bool),
        process: usize,
    ) -> Result<Opened> {
        self.version()?;
        let (now, process) = (self.now(), self.processes[process].name.clone());
        let number = self.last_run + 1;
        let opened = self.change(|tables| {
            if tables.latest(job, key).is_none() {
                tables.runs.push(Run {
                    run: number,
                    job: job.into(),
                    key: key.into(),
                    round: 1,
                    state: "open",
                    params: None,
                    value: None,
                    created_at: now,
                    ended_at: None,
                    totals: None,
                    unblocked_at: None,
                });
            }
            let run = tables.latest(job, key).expect("it was made above");
            let opened = Opened {
                run: run.run,
                state: match run.state {
                    "open" => RunState::Open,
                    "abandoned" => RunState::Abandoned,
                    "completed" => RunState::Completed(run.value.clone().unwrap_or_default()),
                    other => return Err(unknown_state(other)),
                },
                params: run.params.get_or_insert_with(|| kept(params)).clone(),
                other: None,
                totals: Totals::default(),
            };
            if let RunState::Completed(_) = opened.state {
                let totals = tables.totals_of(opened.run);
                return Ok(Opened { totals, ..opened });
            }
            let is_at_work =
                |s: &&Start| s.run == opened.run && s.ended_at.is_none() && s.until >= now;
            let mut at_work = tables.starts.iter().filter(is_at_work);
            let is_alive = at_work.any(|s| s.start == start);
            if opened.state == RunState::Open && !is_alive {
                let others = tables.starts.iter().filter(is_at_work);
                let other = others.max_by_key(|s| s.seen_at);
                if let Some(other) = other.filter(|_| alone) {
                    let other = Other {
                        host: other.process.clone(),
                        heard: other.seen_at.as_nanos() as i64,
                        left: other.until - now,
                    };
                    return Ok(Opened {
                        other: Some(other),
                        ..opened
                    });
                }
                // Its lease was over before it has asked again.
                if let Some(known) = tables.starts.iter_mut().find(|s| s.start == start) {
                    (known.seen_at, known.until) = (now, now + lease);
                    // It can be there from an earlier round, in which it has done nothing.
                    known.stop &= known.run == opened.run;
                    known.run = opened.run;
                    return Ok(opened);
                }
                tables.starts.push(Start {
                    start,
                    run: opened.run,
                    process,
                    began_at: now,
                    seen_at: now,
                    until: now + lease,
                    ended_at: None,
                    stop: false,
                    ending: None,
                    failure: None,
                });
            }
            Ok(opened)
        })?;
        self.last_run = self.last_run.max(opened.run);
        Ok(opened)
    }

    fn finish(
        &mut self,
        run: i64,
        start: i64,
        ending: &Ending,
        begun: &[String],
    ) -> Result<Finished> {
        let now = self.now();
        let (name, failure) = match ending {
            Ending::Completed(_) | Ending::AlreadyCompleted => ("completed", None),
            Ending::Stopped(why) => ("stopped", why.clone()),
            Ending::Failed(why) => ("failed", Some(why.clone())),
            Ending::Refused(why) => ("refused", Some(why.clone())),
        };
        let mut starts = self.tables.starts.iter();
        let known = starts.any(|s| (s.run, s.start) == (run, start));
        let mut runs = self.tables.runs.iter();
        let state = runs.find(|r| r.run == run).map(|r| r.state);
        match (ending, state) {
            (Ending::Completed(_), _) if !known => {
                let what = "the run does not know this start";
                Err(Error::new(ErrorKind::Database, what))?;
            }
            _ if !known => return Ok(Finished::Ended),
            (Ending::Completed(_), Some("abandoned")) => {
                Err(Error::new(ErrorKind::Abandoned, "the run was given up"))?;
            }
            (Ending::Completed(_), Some("open")) => {
                let undone = self.tables.undone_or_gone(run, "", begun);
                if !undone.is_empty() {
                    return Ok(Finished::Undone(undone));
                }
            }
            (Ending::Completed(_), Some(other)) if other != "completed" => {
                Err(unknown_state(other))?;
            }
            _ => {}
        }
        self.change(|tables| {
            let totals = tables.totals(run);
            if let Ending::Completed(value) = ending {
                let mut runs = tables.runs.iter_mut();
                if let Some(run) = runs.find(|r| r.run == run && r.state == "open") {
                    (run.state, run.value) = ("completed", Some(kept(value)));
                    (run.ended_at, run.totals) = (Some(now), Some(totals));
                }
            }
            let leases = tables.leases.iter_mut();
            leases
                .filter(|l| l.run == run && l.start == start)
                .for_each(|l| l.owner = 0);
            if let Some(start) = tables.starts.iter_mut().find(|s| s.start == start) {
                (start.ended_at, start.ending) = (Some(now), Some(name));
                start.failure = failure;
            }
        });
        Ok(match ending {
            Ending::Completed(_) => Finished::Completed(self.tables.totals_of(run)),
            _ => Finished::Ended,
        })
    }

    fn unfinished(&self, run: i64, within: &str, begun: &[String]) -> Vec<Unfinished> {
        let now = self.now();
        let is_owned = |step: &str| {
            let mut leases = self.tables.leases.iter();
            leases.any(|l| (l.run, &*l.step) == (run, step) && l.owner != 0 && l.until >= now)
        };
        let steps = self.tables.undone_or_gone(run, within, begun).into_iter();
        let steps = steps.filter(|step| !step[within.len()..].contains(" > "));
        let unfinished = steps.map(|step| Unfinished {
            owned: is_owned(&step),
            step,
        });
        unfinished.collect()
    }

    fn begun(&self, run: i64, within: &str) -> Vec<String> {
        let steps = self.tables.steps.iter().filter(|s| s.run == run);
        let steps = steps.filter_map(|s| s.step.strip_prefix(within).map(|name| (name, &s.step)));
        let steps = steps.filter(|(name, _)| !name.contains(" > "));
        steps.map(|(_, step)| step.clone()).take(10).collect()
    }

    fn split(
        &mut self,
        at: &StepId,
        start: i64,
        inputs: &[Value],
        around: Option<&Claim>,
        seen: &[String],
        formerly: &[String],
    ) -> Vec<String> {
        let (run, step, now) = (at.run, at.step.to_string(), self.now());
        let lost = self.tables.not_done(run, seen);
        let mine = around.is_none_or(|around| {
            let mut leases = self.tables.leases.iter();
            leases.any(|l| l.owner == around.owner)
        });
        if !lost.is_empty()
            || !mine
            || !self.tables.is_open(run)
            || !self.tables.is_at_work(run, start)
            || self.tables.has_step(run, &step)
        {
            return lost;
        }
        if self.tables.is_known(run, &step, formerly) {
            return vec![];
        }
        let parts = (0..).zip(inputs).map(|(part, input)| Part {
            run,
            step: step.clone(),
            part,
            input: kept(input),
            owner: 0,
            seq: 0,
            source: None,
            settings: None,
            position: None,
            sending: None,
            counts: Counts::default(),
            output: None,
            done: false,
            saved_at: None,
        });
        let leases = (0..).zip(inputs).map(|(part, _)| Lease {
            run,
            step: step.clone(),
            part,
            owner: 0,
            start: 0,
            until: Duration::ZERO,
            taken: 0,
            vanished: 0,
            seq: 0,
        });
        self.change(|tables| {
            tables.parts.extend(parts);
            tables.leases.extend(leases);
            let step = Step {
                run,
                step: step.clone(),
                parts: inputs.len(),
                start,
                created_at: now,
                failure: None,
                renamed_to: None,
            };
            tables.take_names(&step, formerly);
            tables.steps.push(step);
        });
        vec![]
    }

    fn rejected(&self, at: &StepId) -> u64 {
        let parts = self.tables.parts.iter();
        let parts = parts.filter(|p| p.run == at.run && p.step == *at.step);
        parts.map(|p| p.counts.rejected).sum()
    }

    /// Until when somebody is saving something for a step or inside of it, at most.
    fn saves_until(&self, run: i64, step: &str) -> Option<Duration> {
        let is_its =
            |lock: &Lock| matches!(lock, Lock::Part(r, s, _) if *r == run && is_in(s, step));
        let mut open = self.open.values();
        let saves = open.find(|tx| tx.locks.iter().any(is_its))?;
        Some(saves.until(self.now()))
    }

    /// Waits for the commits that are in flight.
    fn fail(
        &mut self,
        at: &StepId,
        start: i64,
        failure: &str,
        formerly: &[String],
    ) -> Result<Result<()>, Duration> {
        if let Err(error) = self.reach() {
            return Ok(Err(error.into()));
        }
        let (run, step, now) = (at.run, at.step.to_string(), self.now());
        if !self.tables.is_open(run) || !self.tables.is_at_work(run, start) {
            return Ok(Ok(()));
        }
        if let Some(until) = self.saves_until(run, &step) {
            return Err(until);
        }
        let failed = self.change(|tables| match tables.has_step(run, &step) {
            true if tables.is_undone(run, &step) => tables.end_step(run, &step, failure, now),
            true => Ok(()),
            false if tables.is_known(run, &step, formerly) => Ok(()),
            false => {
                let step = Step {
                    run,
                    step,
                    parts: 0,
                    start,
                    created_at: now,
                    failure: Some(failure.to_owned()),
                    renamed_to: None,
                };
                tables.take_names(&step, formerly);
                tables.steps.push(step);
                Ok(())
            }
        });
        Ok(failed.map_err(Into::into))
    }

    fn take(
        &mut self,
        at: &StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        except: &[i32],
        seen: &[String],
    ) -> Take {
        let (now, run, step) = (self.now(), at.run, &*at.step);
        if !self.tables.is_at_work(run, start) {
            return Take::Closed;
        }
        let open = self.tables.is_open(run);
        let leases = self.tables.leases.clone();
        let leases = leases.iter().filter(|l| l.run == run && l.step == step);
        // What is left if nothing can be taken: whether somebody else works on it or could, and
        // the parts that were given up.
        let (mut best, mut undone, mut others, mut given_up) = (None, false, false, vec![]);
        for l in leases {
            let saved = self.tables.saves(run, step, l.part);
            let (mine, unwanted) = (l.owner == owner, except.contains(&l.part));
            let vanished = l.vanished_for(owner, saved);
            let locked = self.holder(&Lock::Part(run, step.into(), l.part)).is_some();
            let owned = l.owner != 0 && !mine && l.until >= now;
            let lost = l.vanished_for(0, saved) >= VANISHED_LIMIT;
            if open && !owned && !unwanted && !locked && vanished < VANISHED_LIMIT {
                best = best.into_iter().chain([(!mine, vanished, l.part)]).min();
            }
            undone = true;
            others |= owned || !(unwanted || lost);
            if lost && !owned && !unwanted {
                given_up.push(l.part);
            }
        }
        let lost = self.tables.not_done(run, seen);
        match best {
            Some(_) if !lost.is_empty() => return Take::Undone(lost),
            Some((_, vanished, part)) => {
                return Take::Part(self.give(at, part, start, owner, lease, vanished));
            }
            None => {}
        }
        match (self.tables.has_step(run, step), open) {
            (true, _) if !undone => Take::Done(self.done(at)),
            (_, false) => Take::Closed,
            (false, true) => Take::NotSplit,
            (true, true) if others && !lost.is_empty() => Take::Undone(lost),
            (true, true) if others => Take::Wait,
            (true, true) => Take::Left(given_up),
        }
    }

    /// Makes a part the one of this owner.
    fn give(
        &mut self,
        at: &StepId,
        number: i32,
        start: i64,
        owner: i64,
        lease: Duration,
        vanished: i32,
    ) -> Claim {
        let now = self.now();
        self.change(|tables| {
            let saves = tables.saves(at.run, &at.step, number);
            let parts = tables.parts.iter();
            let parts = parts.filter(|p| p.run == at.run && p.step == *at.step);
            let parts = parts.count() as i32;
            let part = tables
                .part(at.run, &at.step, number)
                .expect("it has a lease");
            part.owner = owner;
            let mut claim = Claim::new(at.clone(), number, owner);
            claim.seq = part.seq;
            claim.input = part.input.clone();
            claim.source = part.source.clone();
            claim.settings = part.settings.clone();
            claim.position = part.position.clone();
            claim.sending = part.sending.clone();
            claim.counts = part.counts;
            claim.lease = lease * 2_u32.pow(vanished.unsigned_abs());
            (claim.parts, claim.saves) = (parts, saves);
            let mut leases = tables.leases.iter_mut();
            let row = leases.find(|l| (l.run, &*l.step, l.part) == (at.run, &*at.step, number));
            let row = row.expect("the part is not done");
            row.taken += i32::from(row.owner != owner);
            claim.again = row.taken > 1;
            (row.owner, row.start) = (owner, start);
            (row.vanished, row.seq) = (vanished, saves);
            row.until = now + claim.lease;
            claim
        })
    }

    fn done(&self, at: &StepId) -> Done {
        let mut done = Done::default();
        let parts = self.tables.parts.iter();
        let parts = parts.filter(|p| p.run == at.run && p.step == *at.step);
        let parts: Vec<&Part> = parts.collect();
        for part in &parts {
            done.counts += part.counts;
        }
        if let [only] = parts[..] {
            done.output = only.output.clone().unwrap_or_default();
        }
        let mut steps = self.tables.steps.iter();
        let step = steps.find(|s| s.run == at.run && s.step == *at.step);
        if let Some(step) = step {
            done.failure.clone_from(&step.failure);
            done.renamed_to.clone_from(&step.renamed_to);
        }
        done
    }

    fn beat(&mut self, start: i64, lease: Duration, owners: &[(i64, Duration)]) -> Beat {
        let now = self.now();
        self.change(|tables| {
            let mut beat = Beat::default();
            for start in tables.starts.iter_mut().filter(|s| s.start == start) {
                (start.seen_at, start.until) = (now, now + lease);
                beat.stop = start.stop;
            }
            for (owner, lease) in owners {
                match tables.leases.iter_mut().find(|l| l.owner == *owner) {
                    Some(row) => row.until = now + *lease,
                    None => beat.lost.push(*owner),
                }
            }
            beat
        })
    }

    fn release(&mut self, owner: i64) {
        self.change(|tables| {
            let leases = tables.leases.iter_mut();
            leases
                .filter(|l| l.owner == owner)
                .for_each(|l| l.owner = 0);
        });
    }

    /// Waits for the commits that are in flight. After this the owners cannot save.
    fn abandon(&mut self, job: &str, key: &str) -> Result<Result<(), Error>, Duration> {
        let run = match self.tables.known(job, key) {
            Err(error) => return Ok(Err(error)),
            Ok(run) if run.state == "completed" => {
                return Ok(Err(misuse(format!("the run `{key}` is completed"))));
            }
            Ok(run) => run.run,
        };
        let now = self.now();
        for tx in self.open.values() {
            let mut locks = tx.locks.iter();
            if locks.any(|lock| matches!(lock, Lock::Part(r, ..) if *r == run)) {
                return Err(tx.until(now));
            }
        }
        self.change(|tables| {
            let known = tables.known(job, key).expect("it was there");
            (known.state, known.ended_at) = ("abandoned", Some(now));
            let parts = tables.parts.iter_mut();
            parts
                .filter(|p| p.run == run && !p.done)
                .for_each(|p| p.owner = 0);
            let leases = tables.leases.iter_mut();
            leases.filter(|l| l.run == run).for_each(|l| l.owner = 0);
        });
        Ok(Ok(()))
    }

    fn again(&mut self, job: &str, key: &str) -> Result<(), Error> {
        let last = self.tables.known(job, key)?.clone();
        if last.state == "open" {
            return Err(misuse(format!("the run `{key}` is open")));
        }
        self.last_run += 1;
        let next = Run {
            run: self.last_run,
            round: last.round + 1,
            state: "open",
            params: None,
            value: None,
            created_at: self.now(),
            ended_at: None,
            totals: None,
            unblocked_at: None,
            ..last
        };
        self.change(|tables| tables.runs.push(next));
        Ok(())
    }

    fn unblock(&mut self, job: &str, key: &str) -> Result<(), Error> {
        let (now, run) = (self.now(), self.tables.known(job, key)?.run);
        let free = |l: &&mut Lease| l.run == run && (l.owner == 0 || l.until < now);
        self.change(|tables| {
            for lease in tables.leases.iter_mut().filter(free) {
                (lease.owner, lease.vanished) = (0, 0);
            }
            let mut runs = tables.runs.iter_mut();
            if let Some(run) = runs.find(|r| r.run == run) {
                run.unblocked_at = Some(now);
            }
        });
        Ok(())
    }

    fn stop(&mut self, job: &str, key: &str) -> Result<u64, Error> {
        let (now, run) = (self.now(), self.tables.known(job, key)?);
        if run.state != "open" {
            return Err(misuse(format!("the run `{key}` is not open")));
        }
        let run = run.run;
        let is_at_work = |s: &&mut Start| s.run == run && s.ended_at.is_none() && s.until >= now;
        Ok(self.change(|tables| {
            let mut asked = 0;
            for start in tables.starts.iter_mut().filter(is_at_work) {
                start.stop = true;
                asked += 1;
            }
            asked
        }))
    }

    /// Waits for the commits that are in flight.
    fn drop_step(
        &mut self,
        job: &str,
        key: &str,
        step: &str,
    ) -> Result<Result<(), Error>, Duration> {
        let run = match self.tables.known(job, key) {
            Err(error) => return Ok(Err(error)),
            Ok(run) if run.state != "open" => {
                return Ok(Err(misuse(format!("the run `{key}` is not open"))));
            }
            Ok(run) => run.run,
        };
        if let Some(until) = self.saves_until(run, step) {
            return Err(until);
        }
        let now = self.now();
        let mut leases = self.tables.leases.iter();
        let is_owned =
            leases.any(|l| l.run == run && is_in(&l.step, step) && l.owner != 0 && l.until >= now);
        let why = match self.tables.is_there(run, step) {
            false => "is not one of them",
            true if !self.tables.is_undone(run, step) => "is done",
            true if is_owned => "has a part on which somebody works",
            true => return Ok(self.change(|tables| tables.end_step(run, step, TAKEN_OUT, now))),
        };
        Ok(Err(misuse(format!(
            "of the steps of the run `{key}`, `{step}` cannot be taken out: it {why}"
        ))))
    }

    /// Whether a run is one of those that somebody asks for.
    fn is_like(&self, run: &Run, query: &RunQuery) -> bool {
        let now = self.now();
        let is_idle = |time: Duration| {
            // One that was refused has not worked.
            let has_worked = |s: &&Start| s.run == run.run && s.ending != Some("refused");
            let mut starts = self.tables.starts.iter().filter(has_worked);
            let is_over = |since: Duration| now.saturating_sub(since) >= time;
            is_over(run.created_at)
                && starts.all(|s| {
                    let is_alive = s.ended_at.is_none() && s.until >= now;
                    !is_alive && is_over(s.ended_at.map_or(s.seen_at, |at| at.max(s.seen_at)))
                })
        };
        let has_ended =
            |time: Duration| run.ended_at.is_some_and(|at| now.saturating_sub(at) > time);
        let was_completed = |time: Duration| run.state == "completed" && !has_ended(time);
        let is_unclean = || {
            let Totals { counts, left_out } = self.tables.totals_of(run.run);
            run.state == "completed" && counts.rejected + counts.in_doubt + left_out > 0
        };
        query.of_job().is_none_or(|job| run.job == job)
            && query.of_key().is_none_or(|key| run.key == key)
            && (!query.is_open() || run.state == "open")
            && query.idle_for().is_none_or(is_idle)
            && (!query.is_unclean() || is_unclean())
            && query.completed_for().is_none_or(was_completed)
            && query.ended_for().is_none_or(has_ended)
    }

    fn run_info(&self, r: &Run) -> RunInfo {
        let Totals { counts, left_out } = self.tables.totals_of(r.run);
        let mut info = RunInfo::default();
        (info.run, info.round) = (r.run, r.round as u32);
        (info.job, info.key, info.state) = (r.job.clone(), r.key.clone(), r.state.into());
        (info.params, info.value) = (r.params.clone(), r.value.clone());
        (info.created_at, info.ended_at) = (time(r.created_at), r.ended_at.map(time));
        info.unblocked_at = r.unblocked_at.map(time);
        (info.counts, info.left_out) = (counts, left_out);
        let starts = self.tables.starts.iter().filter(|s| s.run == r.run);
        let starts: Vec<_> = starts.map(|s| self.start_info(s)).collect();
        info.starts = starts.len() as u64;
        info.at_work = starts.iter().filter(|s| s.is_alive).count() as u64;
        // The last of those that are at work. If there is none, all of them are the same in this.
        let last = starts.into_iter().enumerate();
        let last = last.max_by_key(|(number, s)| (s.is_alive.then_some(s.seen_at), *number));
        info.last_start = last.map(|(_, start)| start);
        info
    }

    fn start_info(&self, s: &Start) -> StartInfo {
        let mut start = StartInfo::default();
        start.start = s.start;
        start.host.clone_from(&s.process);
        (start.began_at, start.seen_at) = (time(s.began_at), time(s.seen_at));
        start.ended_at = s.ended_at.map(time);
        start.is_alive = s.ended_at.is_none() && s.until >= self.now();
        (start.ending, start.failure) = (s.ending.map(Into::into), s.failure.clone());
        start
    }

    fn run_infos(&self, query: &RunQuery) -> Vec<RunInfo> {
        let runs = self.tables.runs.iter().rev();
        let runs = runs.filter(|run| self.is_like(run, query));
        let runs = runs.take(query.most() as usize);
        runs.map(|run| self.run_info(run)).collect()
    }

    fn start_infos(&self, run: i64, limit: u32) -> Vec<StartInfo> {
        let starts = self.tables.starts.iter().rev().filter(|s| s.run == run);
        let starts = starts.take(limit as usize).map(|s| {
            let mut start = self.start_info(s);
            let works = self.tables.works.iter().filter(|w| w.start == s.start);
            start.steps = works.map(work_info).collect();
            start
                .steps
                .sort_by(|a, b| (a.began_at, &a.step).cmp(&(b.began_at, &b.step)));
            start
        });
        starts.collect()
    }

    /// Writes down what a start has done for its steps, unless it has ended. It has come to a step when it did so the first time.
    fn note(&mut self, run: i64, start: i64, work: &[Work]) {
        let now = self.now();
        if !self.tables.is_at_work(run, start) {
            return;
        }
        self.change(|tables| {
            for work in work {
                let row = Worked {
                    start,
                    step: work.step.to_string(),
                    run,
                    began_at: now.saturating_sub(work.began),
                    seen_at: now,
                    ended_at: work.ended.map(|ago| now.saturating_sub(ago)),
                    ending: work.ending,
                    failure: work.failure.clone(),
                    parts: work.parts,
                    counts: work.counts,
                    times: work.times,
                };
                let mut works = tables.works.iter_mut();
                match works.find(|w| (w.start, &w.step) == (start, &row.step)) {
                    Some(known) => {
                        let began_at = known.began_at;
                        *known = Worked { began_at, ..row };
                    }
                    None => tables.works.push(row),
                }
            }
        });
    }

    fn step_infos(&self, run: i64) -> Vec<StepInfo> {
        let now = self.now();
        let steps = self.tables.steps.iter();
        let steps = steps.filter(|s| s.run == run && s.renamed_to.is_none());
        let steps = steps.map(|s| {
            let mut info = StepInfo::default();
            (info.step, info.parts) = (s.step.clone(), s.parts as u64);
            (info.failure, info.created_at) = (s.failure.clone(), time(s.created_at));
            for part in self
                .tables
                .parts
                .iter()
                .filter(|p| p.run == run && p.step == s.step)
            {
                info.done += u64::from(part.done);
                info.counts += part.counts;
                info.saved_at = info.saved_at.max(part.saved_at.map(time));
                let note = part.sending.as_ref().filter(|_| !part.done);
                info.files
                    .extend(note.and_then(|note| noted_file(part.part, note)));
            }
            for lease in self
                .tables
                .leases
                .iter()
                .filter(|l| l.run == run && l.step == s.step)
            {
                let is_owned = lease.owner != 0 && lease.until >= now;
                let saved = self.tables.saves(run, &s.step, lease.part);
                info.owned += u64::from(is_owned);
                if !is_owned && lease.vanished_for(0, saved) >= VANISHED_LIMIT {
                    info.given_up.push(lease.part as usize);
                }
            }
            info
        });
        steps.collect()
    }

    fn reject_infos(&self, run: i64, skip: u64, limit: u32) -> Vec<RejectInfo> {
        let rejects = self.tables.rejects.iter().filter(|r| r.run == run);
        let rejects = rejects.skip(skip as usize).take(limit as usize).map(|r| {
            let mut info = RejectInfo::default();
            (info.step, info.part) = (r.step.clone(), r.part as usize);
            (info.position, info.kind) = (r.position.clone(), r.kind.into());
            info.reason.clone_from(&r.reason);
            (info.item, info.created_at) = (r.item.clone(), time(r.created_at));
            info
        });
        rejects.collect()
    }

    fn delete(&mut self, ended: Duration) -> u64 {
        let now = self.now();
        let is_old = |r: &&Run| r.ended_at.is_some_and(|at| now.saturating_sub(at) > ended);
        let old: BTreeSet<_> = self
            .tables
            .runs
            .iter()
            .filter(is_old)
            .map(|r| r.run)
            .collect();
        self.change(|tables| {
            tables.runs.retain(|r| !old.contains(&r.run));
            tables.starts.retain(|s| !old.contains(&s.run));
            tables.steps.retain(|s| !old.contains(&s.run));
            tables.parts.retain(|p| !old.contains(&p.run));
            tables.leases.retain(|l| !old.contains(&l.run));
            tables.rejects.retain(|r| !old.contains(&r.run));
            tables.works.retain(|w| !old.contains(&w.run));
        });
        old.len() as u64
    }
}

fn work_info(w: &Worked) -> WorkInfo {
    let mut info = WorkInfo::default();
    info.step.clone_from(&w.step);
    (info.began_at, info.seen_at) = (time(w.began_at), time(w.seen_at));
    (info.ended_at, info.ending) = (w.ended_at.map(time), w.ending.map(Into::into));
    info.failure.clone_from(&w.failure);
    (info.parts, info.counts, info.times) = (w.parts, w.counts, w.times);
    info
}

/// The clock of the test begins with that of all computers.
fn time(since: Duration) -> SystemTime {
    SystemTime::UNIX_EPOCH + since
}

fn misuse(message: String) -> Error {
    Error::new(ErrorKind::Misuse, message)
}

/// A value the way a database gives it back, which keeps its text.
fn kept(value: &Value) -> Value {
    let kept = serde_json::from_str(&value.to_string());
    kept.unwrap_or_else(|e| panic!("no store could read this back: {e}"))
}

impl Store for Sim {
    type Tx = SimTx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        let show = |_: &mut _, o: &Opened| match &o.other {
            None => format!("run {}, {:?}", o.run, o.state),
            Some(other) => format!("run {}, {} is in the way", o.run, other.host),
        };
        let start = (start, lease, alone);
        let open = move |s: &mut State| s.open_run(job, key, params, start, self.process);
        Box::pin(self.call(format!("open {job}/{key}"), open, show))
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        let show = |_: &mut _, finished: &Finished| match finished {
            Finished::Ended | Finished::Completed(_) => "ok".into(),
            Finished::Undone(undone) => format!("not done: {undone:?}"),
        };
        let finish = move |s: &mut State| s.finish(run, start, ending, begun);
        Box::pin(self.call(format!("finish: {ending:?}"), finish, show))
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        let show = |_: &mut _, steps: &Vec<Unfinished>| {
            let steps = steps.iter().map(|s| (&s.step, s.owned));
            format!("(step, owned) {:?}", steps.collect::<Vec<_>>())
        };
        let find = move |s: &mut State| Ok(s.unfinished(run, within, begun));
        Box::pin(self.call(format!("unfinished {within:?}"), find, show))
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        let show = |_: &mut _, steps: &Vec<String>| format!("{steps:?}");
        let find = move |s: &mut State| Ok(s.begun(run, within));
        Box::pin(self.call(format!("begun {within:?}"), find, show))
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
        let what = format!("split {} into {}", at.step, inputs.len());
        let show = |_: &mut _, lost: &Vec<String>| match lost.is_empty() {
            true => "ok".into(),
            false => format!("lost: {lost:?}"),
        };
        let split = move |s: &mut State| Ok(s.split(at, start, inputs, around, seen, formerly));
        Box::pin(self.call(what, split, show))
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
        let mut what = format!("take {}", at.step);
        if !except.is_empty() {
            what += &format!(" except {except:?}");
        }
        let take = move |s: &mut State| Ok(s.take(at, start, owner, lease, except, seen));
        Box::pin(self.call(what, take, show_take))
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        let show = |_: &mut _, done: &Option<Done>| match done {
            Some(_) => "done".into(),
            None => "not done".into(),
        };
        let done = move |s: &mut State| {
            let (run, step) = (at.run, &*at.step);
            let is_done = s.tables.has_step(run, step) && !s.tables.is_undone(run, step);
            Ok(is_done.then(|| s.done(at)))
        };
        Box::pin(self.call(format!("done {}", at.step), done, show))
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        let count = move |s: &mut State| Ok(s.rejected(at));
        Box::pin(self.call(format!("rejected {}", at.step), count, |_, n| n.to_string()))
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            self.travel().await;
            let failed = self
                .when_free(|s| s.fail(at, start, failure, formerly))
                .await;
            let outcome = match &failed {
                Ok(()) => "ok".into(),
                Err(error) => format!("error: {error}"),
            };
            self.note(format!("fail {}: {failure} -> {outcome}", at.step));
            self.travel().await;
            failed
        })
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        let what = format!(
            "beat {}",
            self.state().owner_names(owners.iter().map(|o| o.0))
        );
        let beat = move |s: &mut State| Ok(s.beat(start, lease, owners));
        let show = |s: &mut State, beat: &Beat| match beat {
            Beat { stop: true, .. } => "stop".into(),
            Beat { lost, .. } if lost.is_empty() => "none lost".into(),
            Beat { lost, .. } => format!("{} lost", s.owner_names(lost.iter().copied())),
        };
        Box::pin(self.call(what, beat, show))
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        let steps: Vec<_> = work.iter().map(|work| &*work.step).collect();
        let what = format!("note {steps:?}");
        let note = move |s: &mut State| {
            s.note(run, start, work);
            Ok(())
        };
        Box::pin(self.call(what, note, |_, ()| "ok".into()))
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        let what = format!("release {}", self.state().owner_names([owner].into_iter()));
        let release = move |s: &mut State| {
            s.release(owner);
            Ok(())
        };
        Box::pin(self.call(what, release, |_, ()| "ok".into()))
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        let rooms = self.db.rooms.lock().unwrap_or_else(PoisonError::into_inner);
        let rooms = rooms.clone();
        Box::pin(async move {
            match rooms {
                Some(rooms) => rooms.room(is_urgent).await,
                None => Room::default(),
            }
        })
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<SimTx>> {
        Box::pin(async move {
            let what = format!("begin for {}", self.state().part_name(claim));
            let begin = |s: &mut State| Ok(s.begin(self.process, claim.lease));
            // Made before the way back, so that it ends if nobody waits for the answer.
            let sim = Sim {
                point: None,
                ..self.clone()
            };
            let mut tx = SimTx {
                sim,
                id: 0,
                lease: claim.lease,
                ended: false,
            };
            self.call(
                what,
                |s| begin(s).inspect(|id| tx.id = *id),
                |_, _| "ok".into(),
            )
            .await?;
            Ok(tx)
        })
    }

    fn gone<'a>(&'a self, tx: &SimTx) -> Fut<'a, BoxError> {
        let (id, pause) = (tx.id, tx.lease / 3);
        Box::pin(async move {
            loop {
                sleep(pause).await;
                self.travel().await;
                let is_gone = {
                    let s = self.state();
                    s.reach().is_ok() && s.lost.contains(&id)
                };
                self.travel().await;
                if is_gone {
                    self.note("the transaction is gone");
                    return SimError::lost().into();
                }
            }
        })
    }

    fn has_savepoints(&self) -> bool {
        self.db.has_savepoints.load(Relaxed)
    }

    fn savepoint<'a>(&'a self, tx: &'a mut SimTx) -> Fut<'a, Result<(), CommitError>> {
        let id = (!tx.ended).then_some(tx.id);
        Box::pin(self.about_a_savepoint("savepoint", id, State::set_savepoint))
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut SimTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        let id = (!tx.ended).then_some(tx.id);
        let back = |s: &mut State, id| s.back_to_savepoint(id, claim);
        Box::pin(self.about_a_savepoint("back to the savepoint", id, back))
    }

    fn check<'a>(
        &'a self,
        tx: &'a mut SimTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            self.travel().await;
            let result = match tx.ended {
                true => Err(CommitError::Ended),
                false => {
                    let checked = self.constraints(tx.id).await;
                    let mut s = self.state();
                    match s.answers(tx.id) {
                        Err(e) => Err(CommitError::Unknown(e.into())),
                        Ok(()) if !s.is_owner(claim) => Err(CommitError::NotOwner),
                        Ok(()) => checked.map_err(|e| CommitError::Refused(e.into())),
                    }
                }
            };
            let outcome = match &result {
                Ok(()) => "ok".into(),
                Err(CommitError::Refused(error) | CommitError::Unknown(error)) => {
                    format!("error: {error}")
                }
                Err(error) => format!("{error:?}"),
            };
            self.note(format!("check -> {outcome}"));
            self.travel().await;
            result
        })
    }

    fn commit<'a>(
        &'a self,
        tx: SimTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.commit_in(tx, claim, save, None))
    }

    fn rollback<'a>(&'a self, tx: SimTx) -> Fut<'a, ()> {
        Box::pin(async move {
            self.travel().await;
            self.note("rollback");
            drop(tx);
            self.travel().await;
        })
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(async move {
            self.travel().await;
            let settled = self.when_free(|s| s.settle(claim, seq)).await;
            let what = format!("settle {}, save {seq}", self.state().part_name(claim));
            let outcome = settled.as_ref();
            let outcome = outcome.map_or_else(|e| format!("error: {e}"), |s| format!("{s:?}"));
            self.note(format!("{what} -> {outcome}"));
            self.travel().await;
            Ok(settled?)
        })
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        let own = causes(error).find_map(|e| e.downcast_ref::<SimError>());
        own.map(|e| e.cause)
    }

    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        Box::pin(ready(Ok(())))
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Box::pin(ready(Sim::prepare(self)))
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        Box::pin(async move {
            let s = self.state();
            s.answers_an_operator()?;
            Ok(time(s.now()))
        })
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            self.travel().await;
            self.state().version()?;
            let result = self.when_free(|s| s.abandon(job, key)).await;
            self.note(format!("abandon {job}/{key} -> {result:?}"));
            result
        })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            self.travel().await;
            self.state().version()?;
            let result = self.state().again(job, key);
            self.note(format!("again {job}/{key} -> {result:?}"));
            result
        })
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            self.travel().await;
            self.state().version()?;
            let result = self.state().unblock(job, key);
            self.note(format!("unblock {job}/{key} -> {result:?}"));
            result
        })
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        Box::pin(async move {
            self.travel().await;
            self.state().version()?;
            let result = self.state().stop(job, key);
            self.note(format!("stop {job}/{key} -> {result:?}"));
            result
        })
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            self.travel().await;
            self.state().version()?;
            let result = self.when_free(|s| s.drop_step(job, key, step)).await;
            self.note(format!("drop {step} of {job}/{key} -> {result:?}"));
            result
        })
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        Box::pin(async move {
            let s = self.state();
            s.answers_an_operator()?;
            Ok(s.run_infos(query))
        })
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        let find = move |s: &mut State| {
            let runs = s.tables.runs.iter();
            let rounds = runs.filter(|r| r.job == job && r.key == key);
            let last = rounds.max_by_key(|r| r.round);
            last.map(|run| s.run_info(run))
        };
        let show = |run: &Option<RunInfo>| match run {
            Some(run) => format!("run {}", run.run),
            None => "none".into(),
        };
        Box::pin(self.reads(format!("find {job}/{key}"), find, show))
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        let read = move |s: &mut State| s.start_infos(run, limit);
        let show = |starts: &Vec<StartInfo>| format!("{} of them", starts.len());
        Box::pin(self.reads("starts".into(), read, show))
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        let read = move |s: &mut State| s.step_infos(run);
        let show = |steps: &Vec<StepInfo>| format!("{} of them", steps.len());
        Box::pin(self.reads("steps".into(), read, show))
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        Box::pin(async move {
            let s = self.state();
            s.answers_an_operator()?;
            Ok(s.reject_infos(run, skip, limit))
        })
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        Box::pin(async move {
            let mut s = self.state();
            s.answers_an_operator()?;
            Ok(s.delete(ended))
        })
    }
}

impl State {
    fn settle(&mut self, claim: &Claim, seq: i64) -> Result<Result<Settled, SimError>, Duration> {
        if let Err(error) = self.reach() {
            return Ok(Err(error));
        }
        if let Some(other) = self.holder(&Lock::part(claim)) {
            return Err(self.open[&other].until(self.now()));
        }
        let part = self.tables.part(claim.at.run, &claim.at.step, claim.part);
        Ok(match part {
            None => Ok(Settled::NotOwner),
            Some(part) if part.owner != claim.owner => Ok(Settled::NotOwner),
            Some(part) if part.seq >= seq => Ok(Settled::Saved),
            Some(_) => Ok(Settled::NotSaved),
        })
    }
}

fn show_counts(counts: Counts) -> String {
    let all = [
        ("read", counts.read),
        ("written", counts.written),
        ("rejected", counts.rejected),
        ("in doubt", counts.in_doubt),
    ];
    let some = all.iter().filter(|(_, n)| *n > 0);
    some.map(|(name, n)| format!(", {n} {name}")).collect()
}

fn show_save(save: &Save) -> String {
    let mut text = format!("save {}", save.seq);
    if let Some(position) = &save.position {
        text += &format!(", position {position}");
    }
    if let Some(sending) = &save.sending {
        text += &format!(", sending {sending}");
    }
    text += &show_counts(save.counts);
    for reject in &save.rejects {
        text += &format!(", reject {} ({})", reject.position, reject.kind);
    }
    if save.done {
        text += ", done";
    }
    text
}

fn show_take(s: &mut State, take: &Take) -> String {
    let claim = match take {
        Take::Part(claim) => claim,
        Take::Done(done) => return format!("done{}", show_counts(done.counts)),
        Take::NotSplit => return "not split".into(),
        other => return format!("{other:?}"),
    };
    let mut text = format!("{}, save {}", s.part_name(claim), claim.seq);
    if let Some(position) = &claim.position {
        text += &format!(", position {position}");
    }
    if let Some(sending) = &claim.sending {
        text += &format!(", sending {sending}");
    }
    if claim.again {
        text += ", again";
    }
    text + &format!(", lease {:?}", claim.lease)
}

/// A transaction of a [`Sim`], as the functions of a job get it.
pub struct SimTx {
    sim: Sim,
    id: u64,
    lease: Duration,
    /// The function of the job has ended it.
    ended: bool,
}

impl SimTx {
    /// Writes a new row. If the key is there, this fails with [`Cause::Data`]. If another
    /// transaction has the row, it waits for that one to end.
    pub async fn insert(&mut self, table: &str, key: i64, value: impl Display) -> Result<()> {
        let (row, value) = ((table.to_owned(), key), value.to_string());
        let lock = Some(Lock::Row(row.clone()));
        self.statement(format!("insert {table} {key}"), lock, |s, id| {
            if s.see(id, &row).is_some() {
                return Err(SimError::there(&row));
            }
            s.write(id, row, Some(value));
            Ok(())
        })
        .await
    }

    /// Writes a new row whose key is only looked at by [`Store::check`] and by the commit, like a
    /// constraint that is `deferrable initially deferred`.
    pub async fn insert_deferred(
        &mut self,
        table: &str,
        key: i64,
        value: impl Display,
    ) -> Result<()> {
        let (row, value) = ((table.to_owned(), key), value.to_string());
        self.statement(format!("insert deferred {table} {key}"), None, |s, id| {
            s.usable(id)?.deferred.push((row, value));
            Ok(())
        })
        .await
    }

    /// Writes a row, whether the key is there or not. [`Row::writes`] counts how often that
    /// happened.
    pub async fn upsert(&mut self, table: &str, key: i64, value: impl Display) -> Result<()> {
        let (row, value) = ((table.to_owned(), key), value.to_string());
        let lock = Some(Lock::Row(row.clone()));
        self.statement(format!("upsert {table} {key}"), lock, |s, id| {
            s.write(id, row, Some(value));
            Ok(())
        })
        .await
    }

    /// Deletes a row, if it is there.
    pub async fn delete(&mut self, table: &str, key: i64) -> Result<()> {
        let row = (table.to_owned(), key);
        let lock = Some(Lock::Row(row.clone()));
        self.statement(format!("delete {table} {key}"), lock, |s, id| {
            s.write(id, row, None);
            Ok(())
        })
        .await
    }

    /// The value of a row, if it is there. It is not locked.
    pub async fn get(&mut self, table: &str, key: i64) -> Result<Option<String>> {
        let row = (table.to_owned(), key);
        self.statement(format!("get {table} {key}"), None, |s, id| {
            let deferred = &s.usable(id)?.deferred;
            let deferred = deferred.iter().find(|(other, _)| *other == row);
            let deferred = deferred.map(|(_, value)| value.clone());
            Ok(deferred.or_else(|| s.see(id, &row)))
        })
        .await
    }

    /// A statement that fails. Like any other error this spoils the transaction, also if the
    /// caller swallows it.
    pub async fn fail(&mut self, cause: Cause) -> Result<()> {
        self.statement("a statement".into(), None, |_, _| {
            Err(SimError::new(cause, "the statement failed"))
        })
        .await
    }

    /// What has to come first in a transaction, as if it chose the isolation level: it fails if anything was written there, and
    /// behind a savepoint.
    pub async fn isolate(&mut self) -> Result<()> {
        self.statement("isolate".into(), None, |s, id| {
            let tx = s.usable(id)?;
            if tx.savepoint.is_none() && tx.writes.is_empty() && tx.deferred.is_empty() {
                return Ok(());
            }
            let message = "this has to come before anything else in the transaction";
            Err(SimError::new(Cause::Other, message))
        })
        .await
    }

    /// Commits the transaction, which only the engine may do (R20). Each statement after this is
    /// committed on its own.
    pub async fn commit(&mut self) -> Result<()> {
        self.sim.travel().await;
        let checked = self.sim.constraints(self.id).await;
        self.sim.note("THE JOB COMMITS THE TRANSACTION");
        if checked.is_ok() {
            self.sim.state().apply(self.id);
        }
        self.end();
        self.ended = true;
        self.sim.db.ended.notify_waiters();
        self.sim.travel().await;
        Ok(checked?)
    }

    /// Rolls the transaction back, which only the engine may do (R20). Each statement after this
    /// is committed on its own.
    pub async fn rollback(&mut self) -> Result<()> {
        self.sim.travel().await;
        self.sim.note("THE JOB ROLLS THE TRANSACTION BACK");
        self.end();
        self.ended = true;
        self.sim.travel().await;
        Ok(())
    }

    /// Makes everything after this fail, for a call that failed on the way.
    pub(crate) fn spoil(&mut self) {
        let mut s = self.sim.state();
        s.open.entry(self.id).and_modify(|tx| tx.spoiled = true);
    }

    fn end(&self) {
        let mut s = self.sim.state();
        if s.open.get(&self.id).is_some_and(|tx| !tx.in_flight) {
            s.open.remove(&self.id);
            drop(s);
            self.sim.db.ended.notify_waiters();
        }
    }

    async fn statement<T>(
        &mut self,
        what: String,
        lock: Option<Lock>,
        work: impl FnOnce(&mut State, u64) -> Result<T, SimError>,
    ) -> Result<T> {
        self.sim.travel().await;
        if self.ended {
            self.id = self.sim.state().begin(self.sim.process, self.lease);
        }
        let locked = match lock {
            Some(lock) => self.sim.lock(self.id, lock).await,
            None => Ok(()),
        };
        let result = {
            let mut s = self.sim.state();
            let result = locked
                .and_then(|()| s.usable(self.id).map(drop))
                .and_then(|()| work(&mut s, self.id));
            if let Err(error) = &result {
                s.log(&self.sim, format!("{what} -> error: {error}"));
                s.open.entry(self.id).and_modify(|tx| tx.spoiled = true);
            } else {
                s.log(&self.sim, what);
            }
            if self.ended && result.is_ok() {
                s.apply(self.id);
            }
            result
        };
        if self.ended {
            self.end();
            self.sim.db.ended.notify_waiters();
        }
        self.sim.travel().await;
        Ok(result?)
    }
}

/// A transaction that is dropped is rolled back, unless its commit is in flight.
impl Drop for SimTx {
    fn drop(&mut self) {
        self.end();
    }
}

impl fmt::Debug for SimTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SimTx({})", self.id)
    }
}
