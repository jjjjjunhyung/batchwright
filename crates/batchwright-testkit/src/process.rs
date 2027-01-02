//! A process that can be killed, frozen and cut off, inside of one test.
//!
//! A [`Process`] is a [`Store`] around a [`Sim`]. It counts its **points**: every call of the
//! engine to the store, by the name of the function (`open`, `take`, `begin`, `commit` and so on),
//! and every named point inside a function of the job ([`Process::point`]). A [`Fault`] can happen
//! at any point.
//!
//! A test is made of a *program*, which is what the `main` of a process would do, and of processes
//! that start it. It needs `#[tokio::test(start_paused = true)]`, so that a lease of 30 seconds
//! costs no time.
//!
//! # One fault
//!
//! ```
//! use batchwright::{Error, Job, Report, Result};
//! use batchwright_testkit::process::{Fault, Process};
//! use batchwright_testkit::sim::Sim;
//!
//! async fn import(p: Process) -> Result<Report<()>, Error> {
//!     p.job(Job::new("import", "1"), async |cx| {
//!         let orders = cx.step("load").read(p.numbers(1..=7)).chunks(3);
//!         orders.write(async |tx, items| {
//!             for n in items {
//!                 tx.insert("orders", *n, "new").await?;
//!             }
//!             p.point("written").await
//!         }).await?;
//!         Ok(())
//!     }).await
//! }
//!
//! // #[tokio::test(start_paused = true)]
//! async fn r16_the_chunk_and_its_position_are_saved_together() {
//!     let sim = Sim::new(1);
//!
//!     // Killed when the second chunk was committed, before the answer came.
//!     let first = sim.process("a").on("commit", 2, Fault::DieAfter);
//!     assert!(first.start(import).await.died());
//!     assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6]);
//!     assert_eq!(sim.parts()[0].position, Some(6.into()));
//!
//!     // The next start waits for the lease and goes on after item 6.
//!     let report = sim.process("b").start(import).await.ok();
//!     assert_eq!(report.steps[0].counts.written, 7);
//!     assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
//! }
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() { r16_the_chunk_and_its_position_are_saved_together().await }
//! ```
//!
//! # Two processes
//!
//! They run at the same time when their starts are joined. Which of them gets a part depends on
//! the seed. Here the second one begins a second later, so it finds the part taken. The first one
//! is frozen with a transaction open, and the second one takes over.
//!
//! ```
//! # use batchwright::{Error, Job, Report, Result};
//! # use batchwright_testkit::process::{Fault, Process};
//! # use batchwright_testkit::sim::Sim;
//! # use std::time::Duration;
//! # async fn import(p: Process) -> Result<Report<()>, Error> {
//! #     p.job(Job::new("import", "1"), async |cx| {
//! #         let orders = cx.step("load").read(p.numbers(1..=7)).chunks(3);
//! #         orders.write(async |tx, items| {
//! #             for n in items {
//! #                 tx.insert("orders", *n, "new").await?;
//! #             }
//! #             p.point("written").await
//! #         }).await?;
//! #         Ok(())
//! #     }).await
//! # }
//! // #[tokio::test(start_paused = true)]
//! async fn r12_an_owner_that_was_frozen_cannot_save() {
//!     let sim = Sim::new(1);
//!     let a = sim.process("a").on("written", 2, Fault::FreezeBefore(50));
//!     let b = sim.process("b");
//!     let later = async {
//!         tokio::time::sleep(Duration::from_secs(1)).await;
//!         b.start(import).await
//!     };
//!     let (_, b) = tokio::join!(a.start(import), later);
//!     b.ok();
//!
//!     let rows = sim.rows("orders");
//!     let by_b = rows.iter().filter(|row| row.process == "b");
//!     assert_eq!(by_b.map(|row| row.key).collect::<Vec<_>>(), [4, 5, 6, 7]);
//!     assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
//! }
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() { r12_an_owner_that_was_frozen_cannot_save().await }
//! ```
//!
//! [`explore`](crate::explore) runs a program with every fault at every point.
//!
//! # What a program can use
//!
//! | | |
//! |---|---|
//! | [`job`](Process::job) | runs a [`Job`] with the stop signal of the process |
//! | [`numbers`](Process::numbers) | a source of numbers, with a point named `page` for each page |
//! | [`point`](Process::point) | a named point |
//! | [`deliver`](Process::deliver) | sends items to the outside, which [`Sim::sent`] shows |

use crate::sim::{Flight, Sim, SimError, SimTx};
use batchwright::store::{
    Beat, Cause, Claim, CommitError, Done, Ending, Finished, Fut, Opened, RejectInfo, Room,
    RunInfo, RunQuery, Save, Settled, StartInfo, StepId, StepInfo, Store, Take, Unfinished, Work,
    failed_call,
};
use batchwright::{BoxError, Cx, Error, Job, Report, Result, Source, pages};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::error::Error as StdError;
use std::fmt::{self, Debug};
use std::future::{pending, poll_fn};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::ready;
use std::time::{Duration, SystemTime};
use tokio::sync::{Notify, watch};
use tokio::time::sleep;

/// No program of a test should run for longer than this on the paused clock.
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// What can happen at a point. Times are in seconds.
#[derive(Debug, Clone, PartialEq)]
pub enum Fault {
    /// The process is killed before the call has an effect.
    DieBefore,
    /// The process is killed when the call has had its effect.
    DieAfter,
    /// The call fails with this cause and has no effect. A commit is refused.
    FailBefore(Cause),
    /// The call has its effect, but the caller gets an error with this cause. At a commit this is
    /// [`CommitError::Unknown`].
    FailAfter(Cause),
    /// The call never returns and has no effect.
    HangBefore,
    /// The call has its effect and never returns.
    HangAfter,
    /// The call has its effect, and the answer comes so much later. Everything else goes on meanwhile.
    Late(u64),
    /// The process is frozen before the call, with everything it does, and goes on later as if
    /// nothing had happened.
    FreezeBefore(u64),
    /// The process is frozen when the call has had its effect, before the caller has the answer.
    FreezeAfter(u64),
    /// Only at a commit: it stays in flight for some time. Until then its rows are locked.
    InFlight {
        /// For how long.
        secs: u64,
        /// Whether it takes effect in the end.
        lands: bool,
        /// Whether the caller has an error at once, or never an answer.
        error: bool,
    },
    /// The start is asked to stop. The call itself goes on.
    Stop,
    /// The last commits are lost, this many, with all open transactions. Then the call goes on.
    Failover(usize),
    /// The database cannot be reached from now on, for this long.
    Outage(u64),
}

impl Fault {
    /// The faults that [`explore`](crate::explore) tries unless told otherwise.
    pub fn all() -> Vec<Fault> {
        let in_flight = |secs, lands, error| Fault::InFlight { secs, lands, error };
        vec![
            Fault::DieBefore,
            Fault::DieAfter,
            Fault::FailBefore(Cause::Passing),
            Fault::FailAfter(Cause::Passing),
            Fault::FailBefore(Cause::Other),
            Fault::FailAfter(Cause::Other),
            Fault::HangBefore,
            Fault::HangAfter,
            // Shorter than the time limit for a call.
            Fault::Late(20),
            Fault::FreezeBefore(50),
            Fault::FreezeAfter(50),
            in_flight(3, true, true),
            in_flight(3, false, true),
            // Longer than the time limit for a call.
            in_flight(40, true, true),
            in_flight(40, true, false),
            in_flight(40, false, false),
            Fault::Stop,
            Fault::Failover(1),
            // The split, the take and the chunk: everything about a step that has one chunk.
            Fault::Failover(3),
            // The same for a step that has three.
            Fault::Failover(5),
            // Two of them are still shorter than the two minutes in which the engine tries again.
            Fault::Outage(45),
        ]
    }

    /// Whether it makes a difference at this point, and is not the same as another fault.
    pub(crate) fn fits(&self, point: &Point) -> bool {
        match self {
            Fault::InFlight { .. } => point.name == "commit",
            // Nothing takes place at a named point, so before and after are the same.
            Fault::DieAfter | Fault::HangAfter | Fault::Late(_) | Fault::FreezeAfter(_) => {
                point.kind != Kind::Named
            }
            Fault::FailAfter(_) => point.kind != Kind::Named && point.name != "rollback",
            Fault::FailBefore(_) => point.name != "rollback",
            _ => true,
        }
    }
}

/// As it is written in a test.
impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = format!("Fault::{self:?}");
        for cause in ["Passing", "Data", "Other"] {
            text = text.replace(&format!("({cause})"), &format!("(Cause::{cause})"));
        }
        f.write_str(&text)
    }
}

/// A point that a process came to.
#[derive(Debug, Clone, PartialEq)]
pub struct Point {
    /// The function of the store, `deliver`, or the name given to [`Process::point`].
    pub name: &'static str,
    /// What it is.
    pub kind: Kind,
    /// Its place among the points of all processes, in the order of time.
    pub order: usize,
    /// Whether nothing came of it: it failed, it has to wait, or it is a heartbeat or what is written down with one. The engine
    /// repeats such calls for as long as it takes.
    pub idle: bool,
    /// Whether the engine has got an answer from the store, also if it was an error.
    pub answered: bool,
    /// What happened here.
    pub fault: Option<Fault>,
}

/// What a point is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// A call of the engine to the store.
    Store,
    /// Something sent to the outside.
    Outside,
    /// A named point, where nothing takes place.
    Named,
}

/// How a process ended.
#[derive(Debug)]
pub enum End<T, E = Error> {
    /// Its program came to an end and returned this.
    Returned(Result<T, E>),
    /// It was killed.
    Died,
}

impl<T, E: Debug> End<T, E> {
    /// Whether it was killed.
    pub fn died(&self) -> bool {
        matches!(self, End::Died)
    }

    /// What the program returned. Panics if it failed or the process was killed.
    #[track_caller]
    pub fn ok(self) -> T {
        match self {
            End::Returned(Ok(value)) => value,
            End::Returned(Err(error)) => panic!("the process failed: {error:?}"),
            End::Died => panic!("the process was killed"),
        }
    }

    /// Panics if the program failed or the process was killed.
    #[track_caller]
    pub fn completed(self) {
        self.ok();
    }

    /// The error of the program. Panics if there is none.
    #[track_caller]
    pub fn error(self) -> E {
        match self {
            End::Returned(Ok(_)) => panic!("the process did not fail"),
            End::Returned(Err(error)) => error,
            End::Died => panic!("the process was killed"),
        }
    }
}

/// A process on a [`Sim`]. Made by [`Sim::process`]. Cloning it gives another handle to the same
/// process.
#[derive(Clone)]
pub struct Process {
    sim: Sim,
    own: Arc<Own>,
}

struct Own {
    plan: Mutex<Plan>,
    died: Notify,
    stop: watch::Sender<bool>,
}

#[derive(Default)]
struct Plan {
    /// What has not happened yet.
    faults: Vec<(At, Fault)>,
    points: Vec<Point>,
}

/// What the engine asks of a transaction that goes on after that.
enum Question<'a> {
    Savepoint,
    BackToSavepoint(&'a Claim),
    Check(&'a Claim),
}

#[derive(Debug)]
enum At {
    Number(usize),
    Name(&'static str, usize),
}

impl Sim {
    /// A new process that works with this database. The name is for the log.
    pub fn process(&self, name: &str) -> Process {
        let own = Own {
            plan: Mutex::default(),
            died: Notify::new(),
            stop: watch::Sender::new(false),
        };
        Process {
            sim: self.join(name),
            own: Arc::new(own),
        }
    }
}

impl Process {
    /// Plans a fault for the point with this name, when the process comes to it for the `nth`
    /// time, counting from 1.
    pub fn on(self, name: &'static str, nth: usize, fault: Fault) -> Self {
        self.plan().faults.push((At::Name(name, nth), fault));
        self
    }

    /// Plans a fault for the point with this number, counting from 1. The log shows the numbers.
    pub fn at(self, number: usize, fault: Fault) -> Self {
        self.plan().faults.push((At::Number(number), fault));
        self
    }

    /// Runs a program in this process until it returns or the process is killed.
    ///
    /// Panics if a fault that was planned did not happen, because then the test did not test what
    /// it says, and if the program still runs after a day of the paused clock.
    pub async fn start<T, E>(
        &self,
        program: impl AsyncFnOnce(Process) -> Result<T, E>,
    ) -> End<T, E> {
        let end = self.live(program(self.clone())).await;
        let missed = self.missed();
        assert!(missed.is_empty(), "this fault never happened: {missed:?}");
        end.map_or(End::Died, End::Returned)
    }

    /// Runs a job, the way a program does that hands its signal to stop to the job.
    pub async fn job<T, W>(&self, job: Job, work: W) -> Result<Report<T>, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFnOnce(Cx<SimTx>) -> Result<T>,
    {
        // So that the same case takes the same way, with the same random pauses.
        let job = job.seed(self.sim.number());
        job.stop_on(self.stopped()).run(self, work).await
    }

    /// A named point in a function of the job. It returns an error if one is planned here.
    pub async fn point(&self, name: &'static str) -> Result<()> {
        let (sim, fault) = self.arrive(name, Kind::Named).await;
        sim.note(name);
        self.before(&sim, &fault).await?;
        sim.travel().await;
        self.after(&fault).await?;
        Ok(())
    }

    /// Sends items to the outside. `again` is what the engine told the function.
    pub async fn deliver(&self, items: &[i64], again: bool) -> Result<()> {
        let (sim, fault) = self.arrive("deliver", Kind::Outside).await;
        self.before(&sim, &fault).await?;
        sim.travel().await;
        sim.deliver(items, again);
        sim.travel().await;
        self.after(&fault).await?;
        Ok(())
    }

    /// A source of these numbers, which have to ascend. It reads them in pages of 4, with
    /// [`pages`], and each page is a point with the name `page`.
    pub fn numbers<I>(&self, all: I) -> impl Source<Item = i64, Position = i64> + use<I>
    where
        I: IntoIterator<Item = i64>,
    {
        let process = self.clone();
        let all: Arc<[i64]> = all.into_iter().collect();
        let page = move |after: Option<i64>| {
            let (process, all) = (process.clone(), all.clone());
            async move {
                process.point("page").await?;
                let rest = all.iter().filter(|n| after.is_none_or(|after| **n > after));
                Ok(rest.take(4).copied().collect())
            }
        };
        pages("n", page, |n| *n)
    }

    /// Ready when the process is asked to stop, for [`Job::stop_on`].
    pub fn stopped(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        let mut stop = self.own.stop.subscribe();
        async move {
            if stop.wait_for(|stop| *stop).await.is_err() {
                pending::<()>().await;
            }
        }
    }

    /// Asks the process to stop now.
    pub fn stop(&self) {
        self.sim.note("STOP");
        self.own.stop.send_replace(true);
    }

    /// Kills the process now. Its open transactions are rolled back, and its leases stay.
    pub fn kill(&self) {
        self.sim.kill();
        self.own.died.notify_one();
    }

    /// Freezes the process now.
    pub fn freeze(&self, secs: u64) {
        self.sim.freeze(secs);
    }

    /// The database, for a function of the job that looks at what is saved at this moment.
    pub fn sim(&self) -> &Sim {
        &self.sim
    }

    /// The points it came to, in order. The first one has the number 1.
    pub fn points(&self) -> Vec<Point> {
        self.plan().points.clone()
    }

    /// The planned faults that did not happen.
    pub(crate) fn missed(&self) -> Vec<String> {
        let plan = self.plan();
        let missed = plan.faults.iter();
        missed
            .map(|(at, fault)| format!("{fault:?} at {at:?}"))
            .collect()
    }

    fn plan(&self) -> MutexGuard<'_, Plan> {
        let plan = self.own.plan.lock();
        plan.unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs a program in this process until it returns or the process is killed. A fault that was planned does not have to happen.
    pub async fn live<T>(&self, program: impl Future<Output = T>) -> Option<T> {
        let mut program = Box::pin(program);
        let mut thaw = Box::pin(sleep(Duration::ZERO));
        // Tasks that the engine has spawned are not polled from here. They stop at their next
        // call to the store.
        let running = poll_fn(|cx| {
            if let Some(until) = self.sim.frozen() {
                thaw.as_mut().reset(until);
                ready!(thaw.as_mut().poll(cx));
            }
            program.as_mut().poll(cx)
        });
        let end = tokio::select! {
            biased;
            () = self.own.died.notified() => None,
            end = running => Some(end),
            () = sleep(DAY) => panic!("the process still runs after a day"),
        };
        // It can return at the same instant it is killed.
        end.filter(|_| !self.sim.is_dead())
    }

    /// Counts a point, and says what happens there.
    async fn arrive(&self, name: &'static str, kind: Kind) -> (Sim, Option<Fault>) {
        self.sim.awake().await;
        let mut plan = self.plan();
        let number = plan.points.len() + 1;
        let is_here = |at: &At| match at {
            At::Number(n) => *n == number,
            At::Name(n, nth) => {
                *n == name && *nth == 1 + plan.points.iter().filter(|p| p.name == name).count()
            }
        };
        let planned = plan.faults.iter().position(|(at, _)| is_here(at));
        let fault = planned.map(|index| plan.faults.remove(index).1);
        plan.points.push(Point {
            name,
            kind,
            order: self.sim.next_order(),
            idle: ["beat", "note"].contains(&name),
            answered: false,
            fault: fault.clone(),
        });
        let sim = self.sim.at(number);
        if let Some(fault) = &fault {
            sim.note(format!("{name}: {fault:?}"));
        }
        (sim, fault)
    }

    fn note(&self, sim: &Sim, what: impl FnOnce(&mut Point)) {
        let number = sim.point().expect("it is a call of this process");
        what(&mut self.plan().points[number - 1]);
    }

    fn idle(&self, sim: &Sim) {
        self.note(sim, |point| point.idle = true);
    }

    /// Nothing is awaited after this.
    fn answered<T>(&self, sim: &Sim, answer: T) -> T {
        self.note(sim, |point| point.answered = true);
        answer
    }

    async fn before(&self, sim: &Sim, fault: &Option<Fault>) -> Result<(), SimError> {
        match fault {
            Some(Fault::DieBefore) => self.die().await,
            Some(Fault::FailBefore(cause)) => {
                sim.travel().await;
                return Err(SimError::new(*cause, "the call failed"));
            }
            Some(Fault::HangBefore) => pending().await,
            Some(Fault::FreezeBefore(secs)) => sim.freeze(*secs),
            Some(Fault::Stop) => self.stop(),
            Some(Fault::Failover(commits)) => sim.failover(*commits),
            Some(Fault::Outage(secs)) => sim.outage(*secs),
            _ => {}
        }
        sim.awake().await;
        Ok(())
    }

    async fn after(&self, fault: &Option<Fault>) -> Result<(), SimError> {
        match fault {
            Some(Fault::DieAfter) => self.die().await,
            Some(Fault::FailAfter(cause)) => {
                return Err(SimError::new(*cause, "the answer was lost"));
            }
            Some(Fault::HangAfter) => pending().await,
            Some(Fault::Late(secs)) => sleep(Duration::from_secs(*secs)).await,
            Some(Fault::FreezeAfter(secs)) => self.sim.freeze(*secs),
            _ => {}
        }
        self.sim.awake().await;
        Ok(())
    }

    async fn die(&self) {
        self.kill();
        pending().await
    }

    async fn call<T, F>(&self, name: &'static str, call: impl FnOnce(Sim) -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let (sim, fault) = self.arrive(name, Kind::Store).await;
        let answer = async {
            self.before(&sim, &fault).await?;
            let result = call(sim.clone()).await;
            if result.is_err() {
                self.idle(&sim);
            }
            self.after(&fault).await?;
            result
        };
        let answer = answer.await;
        self.answered(&sim, answer)
    }

    /// The same for a transaction that goes on. If the call fails, nothing else works in there.
    async fn ask(&self, tx: &mut SimTx, question: Question<'_>) -> Result<(), CommitError> {
        let name = match question {
            Question::Savepoint => "savepoint",
            Question::BackToSavepoint(_) => "back_to_savepoint",
            Question::Check(_) => "check",
        };
        let (sim, fault) = self.arrive(name, Kind::Store).await;
        let mut called = self.before(&sim, &fault).await;
        let mut said = Ok(());
        if called.is_ok() {
            said = match question {
                Question::Savepoint => sim.savepoint(tx).await,
                Question::BackToSavepoint(claim) => sim.back_to_savepoint(tx, claim).await,
                Question::Check(claim) => sim.check(tx, claim).await,
            };
            called = self.after(&fault).await;
        }
        let answer = match called {
            Ok(()) => said,
            Err(e) => {
                tx.spoil();
                Err(CommitError::Unknown(e.into()))
            }
        };
        self.answered(&sim, answer)
    }

    /// The same for what an operator does, which has an error type of its own.
    async fn operate<T, F>(
        &self,
        name: &'static str,
        call: impl FnOnce(Sim) -> F,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let call = |sim| async move { Ok(call(sim).await?) };
        let result = self.call(name, call).await;
        result.map_err(|error| {
            let cause = self.cause(&*error);
            failed_call(name, error, cause, |_| None)
        })
    }
}

impl Store for Process {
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
        let open =
            move |sim: Sim| async move { sim.open(job, key, params, start, lease, alone).await };
        Box::pin(self.call("open", open))
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        let finish = move |sim: Sim| async move { sim.finish(run, start, ending, begun).await };
        Box::pin(self.call("finish", finish))
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        let find = move |sim: Sim| async move { sim.unfinished(run, within, begun).await };
        Box::pin(self.call("unfinished", find))
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        let find = move |sim: Sim| async move { sim.begun(run, within).await };
        Box::pin(self.call("begun", find))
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
        let split = move |sim: Sim| async move {
            let split = sim.split(at, start, inputs, around, seen, formerly);
            split.await
        };
        Box::pin(self.call("split", split))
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
        let take = move |sim: Sim| async move {
            let taken = sim.take(at, start, owner, lease, except, seen).await?;
            if taken == Take::Wait {
                self.idle(&sim);
            }
            Ok(taken)
        };
        Box::pin(self.call("take", take))
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        let done = move |sim: Sim| async move { sim.done(at).await };
        Box::pin(self.call("done", done))
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        let count = move |sim: Sim| async move { sim.rejected(at).await };
        Box::pin(self.call("rejected", count))
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        let fail = move |sim: Sim| async move { sim.fail(at, start, failure, formerly).await };
        Box::pin(self.call("fail", fail))
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        let beat = move |sim: Sim| async move { sim.beat(start, lease, owners).await };
        Box::pin(self.call("beat", beat))
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        let note = move |sim: Sim| async move { Store::note(&sim, run, start, work).await };
        Box::pin(self.call("note", note))
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        let release = move |sim: Sim| async move { sim.release(owner).await };
        Box::pin(self.call("release", release))
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        Box::pin(async move {
            let room = self.sim.room(is_urgent).await;
            self.sim.awake().await;
            room
        })
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<SimTx>> {
        let begin = move |sim: Sim| async move { sim.begin(claim).await };
        Box::pin(self.call("begin", begin))
    }

    fn gone<'a>(&'a self, tx: &SimTx) -> Fut<'a, BoxError> {
        self.sim.gone(tx)
    }

    fn has_savepoints(&self) -> bool {
        self.sim.has_savepoints()
    }

    fn savepoint<'a>(&'a self, tx: &'a mut SimTx) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.ask(tx, Question::Savepoint))
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut SimTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.ask(tx, Question::BackToSavepoint(claim)))
    }

    fn check<'a>(
        &'a self,
        tx: &'a mut SimTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.ask(tx, Question::Check(claim)))
    }

    fn commit<'a>(
        &'a self,
        tx: SimTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let (sim, fault) = self.arrive("commit", Kind::Store).await;
            let answer = async {
                let before = self.before(&sim, &fault).await;
                before.map_err(|e| CommitError::Refused(e.into()))?;
                let flight = match fault {
                    Some(Fault::InFlight { secs, lands, error }) => {
                        Some(Flight { secs, lands, error })
                    }
                    _ => None,
                };
                let result = sim.commit_in(tx, claim, save, flight).await;
                let after = self.after(&fault).await;
                after.map_err(|e| CommitError::Unknown(e.into()))?;
                result
            };
            let answer = answer.await;
            self.answered(&sim, answer)
        })
    }

    fn rollback<'a>(&'a self, tx: SimTx) -> Fut<'a, ()> {
        Box::pin(async move {
            let rollback = move |sim: Sim| async move {
                sim.rollback(tx).await;
                Ok(())
            };
            // If this fails, the connection is broken, and the transaction ends with it.
            let _ = self.call("rollback", rollback).await;
        })
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        let settle = move |sim: Sim| async move { sim.settle(claim, seq).await };
        Box::pin(self.call("settle", settle))
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        self.sim.cause(error)
    }

    /// No point for a fault. It changes nothing, and a start asks for it every few seconds for as long as it lives.
    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        self.sim.sign_of_life()
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Store::prepare(&self.sim)
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        Store::now(&self.sim)
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let abandon = move |sim: Sim| async move { sim.abandon(job, key).await };
        Box::pin(self.operate("abandon", abandon))
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let again = move |sim: Sim| async move { sim.again(job, key).await };
        Box::pin(self.operate("again", again))
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let unblock = move |sim: Sim| async move { sim.unblock(job, key).await };
        Box::pin(self.operate("unblock", unblock))
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        let stop = move |sim: Sim| async move { Store::stop(&sim, job, key).await };
        Box::pin(self.operate("stop", stop))
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        let drop = move |sim: Sim| async move { sim.drop_step(job, key, step).await };
        Box::pin(self.operate("drop_step", drop))
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        Store::runs(&self.sim, query)
    }

    // A start with `max_starts` asks for this and the next two as well, and one that finds the run completed for the steps.

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        let find = move |sim: Sim| async move { Store::find(&sim, job, key).await };
        Box::pin(self.operate("find", find))
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        let starts = move |sim: Sim| async move { Store::starts(&sim, run, limit).await };
        Box::pin(self.operate("starts", starts))
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        let steps = move |sim: Sim| async move { Store::steps(&sim, run).await };
        Box::pin(self.operate("steps", steps))
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        Store::rejects(&self.sim, run, skip, limit)
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        self.sim.delete(ended)
    }
}
