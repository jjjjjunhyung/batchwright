//! Runs a program with a fault at every point there is.
//!
//! An [`Explorer`] runs a program without faults and counts its points. Then it runs it again for
//! every fault at every point, and for pairs of faults, one after the other: in the same start, or
//! in two different ones. In every case the program is started again with the same key until the run
//! is completed, and then the check looks at what is there.
//!
//! The engine repeats some calls until something comes of them: it waits for a part, it tries
//! again while the database is away, or it only says that it is alive. In a row of these the first
//! of each kind is a point to explore, and the others are left out.
//!
//! ```
//! use batchwright::{Error, Job, Report, Result};
//! use batchwright_testkit::explore::Explorer;
//! use batchwright_testkit::process::Process;
//!
//! async fn import(p: Process) -> Result<Report<()>, Error> {
//!     p.job(Job::new("import", "1"), async |cx| {
//!         let orders = cx.step("load").read(p.numbers(1..=13)).chunks(3);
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
//! // #[test]
//! fn r16_every_item_is_written_once() {
//!     let explorer = Explorer::new(import, |sim, _case| {
//!         assert_eq!(sim.keys("orders"), (1..=13).collect::<Vec<i64>>());
//!         assert_eq!(sim.parts()[0].counts.written, 13);
//!     });
//!     // Every single fault with three different timings. Without these two calls it is one timing,
//!     // and 1000 pairs of faults as well.
//!     explorer.seeds(1..=3).pairs(0).run();
//! }
//! # fn main() { r16_every_item_is_written_once() }
//! ```
//!
//! This is a plain `#[test]`, not one of tokio, where it would panic. Every case has a runtime of
//! its own with a paused clock, so that it comes out the same way when it is run alone.
//!
//! [`processes`](Explorer::processes) begins with several processes at the same time. The one that
//! has the fault is started again when it ends, and the others go on.
//!
//! # What is checked in every case
//!
//! Besides the check of the test:
//!
//! - The run gets completed, after at most 10 starts.
//! - A start ends with an error only for a reason: an error that is not passing, or an error or a
//!   hang in a function of the job. After a failover, a start that was running may end in any way,
//!   but the next one has to carry the run on. After everything else the engine has to go on by
//!   itself: a passing error is tried again (R19), a commit without an answer is looked up (R18),
//!   and a process that lost its part leaves it to the others (R2, R12). But if a fault cuts off what
//!   a function does after the work of its part, the start says so (R14).
//! - A start that was asked to stop ends as completed or with an error of the kind `Stopped` (R29).
//! - A start that returns without an error has left a completed run (R4).
//! - A start that has ended has given its parts back (R13, R14, R29), and its row says how it ended
//!   (R5). Neither is asked for after an error of the store that is not passing.
//! - No start panics or runs for longer than a day of the paused clock.
//!
//! A job that can never be completed is explored with [`fails`](Explorer::fails).
//!
//! # A case that failed
//!
//! All cases are run, also after some have failed. The test prints the first case of every way in
//! which it went wrong, with the number of others like it, and the log of the first. To run one
//! alone, pass it to [`only`](Explorer::only) in place of [`run`](Explorer::run), the way it was
//! printed:
//!
//! ```ignore
//! explorer.only(Case::new(1).fault(1, 13, Fault::DieAfter));
//! ```
//!
//! The numbers are the start, counted over all processes, and the point in it. The log shows them,
//! too.

use crate::process::{Fault, Kind, Point, Process};
use crate::sim::Sim;
use batchwright::store::Cause;
use batchwright::{BoxError, Error, ErrorKind};
use futures_util::FutureExt;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::any::Any;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};

/// How many starts a run may need. No case has more than two faults.
const STARTS: usize = 10;

/// Runs a program with every fault at every point.
pub struct Explorer<P, C> {
    program: P,
    check: C,
    setup: Box<dyn Fn(&Sim)>,
    seeds: Vec<u64>,
    faults: Vec<Fault>,
    pairs: usize,
    processes: usize,
    fails: bool,
}

/// A seed for the timing, and what happens where.
#[derive(Debug, Clone, PartialEq)]
pub struct Case {
    /// The seed of the [`Sim`].
    pub seed: u64,
    /// The faults, in the order they were planned.
    pub faults: Vec<Planned>,
}

/// A fault of a [`Case`].
#[derive(Debug, Clone, PartialEq)]
pub struct Planned {
    /// Which start, counted from 1 over all processes.
    pub start: usize,
    /// Which point of it, counted from 1.
    pub point: usize,
    /// What happens there.
    pub fault: Fault,
}

impl Case {
    /// A case without faults.
    pub fn new(seed: u64) -> Self {
        let faults = vec![];
        Case { seed, faults }
    }

    /// Adds a fault at a point of a start.
    pub fn fault(mut self, start: usize, point: usize, fault: Fault) -> Self {
        self.faults.push(Planned {
            start,
            point,
            fault,
        });
        self
    }
}

/// As it is written in a test.
impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Case::new({})", self.seed)?;
        for Planned {
            start,
            point,
            fault,
        } in &self.faults
        {
            write!(f, ".fault({start}, {point}, {fault})")?;
        }
        Ok(())
    }
}

/// What an [`Explorer`] found.
#[derive(Debug, Default)]
pub struct Found {
    /// The points of the runs without a fault, over all seeds.
    pub points: usize,
    /// The cases with one fault that were run. These are all there are.
    pub singles: usize,
    /// The cases with two faults that were run.
    pub pairs: usize,
    /// The cases with two faults that there are.
    pub all_pairs: usize,
    /// Faults that were planned for a point that never came. There are none as long as the same
    /// case always takes the same way.
    pub missed: usize,
    /// How many cases went wrong.
    pub failed: usize,
    /// The first case of every way in which it went wrong.
    pub failures: Vec<Failure>,
}

/// A case that went wrong.
#[derive(Debug)]
pub struct Failure {
    /// The case.
    pub case: Case,
    /// What was wrong.
    pub what: String,
    /// Everything that happened in it.
    pub log: String,
    /// How many cases went wrong in this way, this one included. In others the numbers in
    /// [`what`](Self::what) can be different.
    pub cases: usize,
}

impl fmt::Display for Found {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Found {
            points,
            singles,
            pairs,
            all_pairs,
            missed,
            failed,
            failures,
        } = self;
        write!(f, "{points} points, {singles} cases with one fault, ")?;
        write!(f, "{pairs} of {all_pairs} with two, {failed} failed")?;
        match failures.len() {
            0 => {}
            1 => write!(f, " in the same way")?,
            ways => write!(f, " in {ways} ways")?,
        }
        if *missed > 0 {
            write!(f, ", {missed} faults never happened")?;
        }
        Ok(())
    }
}

/// What came out of one case.
struct Ran {
    /// The points of each start.
    starts: Vec<Vec<Point>>,
    missed: usize,
    failure: Option<Failure>,
}

impl<P, C, T, E> Explorer<P, C>
where
    P: AsyncFn(Process) -> Result<T, E>,
    C: Fn(&Sim, &Case),
    E: Into<BoxError>,
{
    /// Explores a program. The check is called at the end of every case, and panics if something
    /// is wrong.
    pub fn new(program: P, check: C) -> Self {
        Explorer {
            program,
            check,
            setup: Box::new(|_| {}),
            seeds: vec![1],
            faults: Fault::all(),
            pairs: 1000,
            processes: 1,
            fails: false,
        }
    }

    /// Prepares the database of each case.
    pub fn setup(mut self, setup: impl Fn(&Sim) + 'static) -> Self {
        self.setup = Box::new(setup);
        self
    }

    /// The seeds for the timing. Everything is done for each of them. Only 1 unless set.
    pub fn seeds(mut self, seeds: impl IntoIterator<Item = u64>) -> Self {
        self.seeds = seeds.into_iter().collect();
        self
    }

    /// The faults to try, [`Fault::all`] unless set.
    pub fn faults(mut self, faults: impl IntoIterator<Item = Fault>) -> Self {
        self.faults = faults.into_iter().collect();
        self
    }

    /// How many cases with two faults to run for each seed, 1000 unless set. If there are more,
    /// these are spread evenly over all of them, always the same ones.
    pub fn pairs(mut self, limit: usize) -> Self {
        self.pairs = limit;
        self
    }

    /// How many processes begin at the same time. 1 unless set.
    pub fn processes(mut self, processes: usize) -> Self {
        self.processes = processes;
        self
    }

    /// Says that the job always ends with an error, so that the run is never completed. Then a
    /// case is over when a start without a fault has ended, which has to fail as well.
    pub fn fails(mut self) -> Self {
        self.fails = true;
        self
    }

    /// Runs all cases and panics if one of them went wrong.
    pub fn run(&self) -> Found {
        let found = self.find();
        println!("{found}");
        let Some(first) = found.failures.first() else {
            return found;
        };
        for Failure {
            case, what, cases, ..
        } in &found.failures
        {
            eprintln!("\n{case}\n    {what}\n    ({cases} in all)");
        }
        eprintln!("\nThe log of {}:\n{}", first.case, first.log);
        panic!("{found}. The first one is {}: {}", first.case, first.what);
    }

    /// Runs one case, prints its log, and panics if it went wrong.
    pub fn only(&self, case: Case) {
        let ran = self.case(&case, true);
        if let Some(failure) = ran.failure {
            panic!("{case}: {}", failure.what);
        }
    }

    /// Runs all cases and returns what was found.
    pub fn find(&self) -> Found {
        let mut found = Found::default();
        for (nth, seed) in self.seeds.iter().enumerate() {
            let clean = Case::new(*seed);
            let ran = self.case(&clean, false);
            found.points += ran.starts.iter().map(Vec::len).sum::<usize>();
            let singles = self.one_more(&clean, &ran.starts);
            found.add(ran);

            let mut first = vec![];
            for next in singles {
                let case = next.to_case(&clean);
                let ran = self.case(&case, false);
                first.push((case, ran.starts.clone()));
                found.singles += 1;
                found.add(ran);
            }

            let all = || {
                first.iter().flat_map(|(case, starts)| {
                    let next = self.one_more(case, starts).into_iter();
                    next.map(move |next| (case, next))
                })
            };
            let count = all().count();
            found.all_pairs += count;
            let stride = stride(count, self.pairs);
            // Each seed takes other ones.
            let chosen = all().skip(nth % stride).step_by(stride);
            for (case, next) in chosen.take(self.pairs) {
                let ran = self.case(&next.to_case(case), false);
                found.pairs += 1;
                found.add(ran);
            }
        }
        found
    }

    /// The faults that can be added to a case, later in time than the last one it has. The points
    /// are those that came when the case was run.
    fn one_more(&self, case: &Case, starts: &[Vec<Point>]) -> Vec<Next<'_>> {
        let last = match case.faults.last() {
            None => 0,
            Some(fault) => {
                let points = starts.get(fault.start - 1);
                match points.and_then(|points| points.get(fault.point - 1)) {
                    Some(point) => point.order,
                    // A job that writes files waits for the disk, and that takes another time in each run. So with several processes this one
                    // can have ended before it came to the point. Then nothing went wrong, and the case is one that was there already.
                    None => return vec![],
                }
            }
        };
        let mut all = vec![];
        for (start, points) in (1..).zip(starts) {
            // The idle calls since something came of one. More of them are like the ones before.
            let mut idle = vec![];
            for (number, point) in (1..).zip(points) {
                if !point.idle {
                    idle.clear();
                } else if idle.contains(&point.name) {
                    continue;
                } else {
                    idle.push(point.name);
                }
                if point.order <= last {
                    continue;
                }
                let faults = self.faults.iter().filter(|fault| fault.fits(point));
                all.extend(faults.map(|fault| Next {
                    start,
                    number,
                    fault,
                }));
            }
        }
        all
    }

    /// Runs one case. It has a runtime of its own, because the tasks that a killed process has left
    /// behind, such as its heartbeat, have to end with the case.
    fn case(&self, case: &Case, print: bool) -> Ran {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_time().start_paused(true).build();
        let runtime = runtime.expect("a runtime needs nothing");
        runtime.block_on(self.case_alone(case, print))
    }

    async fn case_alone(&self, case: &Case, print: bool) -> Ran {
        let sim = Sim::new(case.seed);
        (self.setup)(&sim);
        let last = case.faults.iter().map(|f| f.start).max().unwrap_or(0);
        let mut starts: Vec<Process> = vec![];
        let mut running = FuturesUnordered::new();
        let mut wrong = None;
        while wrong.is_none() {
            while running.len() < self.processes && self.goes_on(&sim, starts.len(), last) {
                let process = self.process(&sim, case, starts.len() + 1);
                starts.push(process.clone());
                running.push(self.start(&sim, starts.len(), process));
            }
            match running.next().await {
                Some(result) => wrong = result.err(),
                None => break,
            }
        }
        drop(running);
        if wrong.is_none() && !self.fails && !sim.completed() {
            wrong = Some(format!("the run is not completed after {STARTS} starts"));
        }
        if wrong.is_none() {
            let check = AssertUnwindSafe(|| (self.check)(&sim, case));
            wrong = catch_unwind(check).err().map(|panic| message(&*panic));
        }
        if print {
            println!("{case}\n{}", sim.log());
        }
        Ran {
            missed: starts.iter().map(|p| p.missed().len()).sum(),
            starts: starts.iter().map(Process::points).collect(),
            failure: wrong.map(|what| Failure {
                case: case.clone(),
                what,
                log: sim.log(),
                cases: 1,
            }),
        }
    }

    /// Whether another start is needed after this many. `last` is the last one with a fault.
    fn goes_on(&self, sim: &Sim, starts: usize, last: usize) -> bool {
        if self.fails {
            return starts < self.processes.max(last + 1);
        }
        starts < self.processes || (starts < STARTS && !sim.completed())
    }

    fn process(&self, sim: &Sim, case: &Case, number: usize) -> Process {
        let process = sim.process(&number.to_string());
        let own = case.faults.iter().filter(|f| f.start == number);
        own.fold(process, |process, f| process.at(f.point, f.fault.clone()))
    }

    /// Runs one start, and says what is wrong with the way it ended.
    async fn start(&self, sim: &Sim, number: usize, process: Process) -> Result<(), String> {
        let failovers = sim.failovers();
        let program = process.live((self.program)(process.clone()));
        let end = match AssertUnwindSafe(program).catch_unwind().await {
            Err(panic) => return Err(format!("start {number} panicked: {}", message(&*panic))),
            Ok(None) => return Ok(()),
            Ok(Some(end)) => end.map(drop).map_err(Into::into),
        };
        if sim.failovers() > failovers {
            return Ok(());
        }
        let points = process.points();
        let wrong = self.wrong_end(sim, &points, end);
        let wrong = wrong.or_else(|| wrong_rows(sim, &points, &number.to_string()));
        wrong.map_or(Ok(()), |wrong| Err(format!("start {number} {wrong}")))
    }

    fn wrong_end(&self, sim: &Sim, points: &[Point], end: Result<(), BoxError>) -> Option<String> {
        let error = match end {
            Ok(()) if self.fails => return Some("did not fail".into()),
            Ok(()) if sim.completed() => return None,
            Ok(()) => {
                return Some("returned without an error, but the run is not completed".into());
            }
            Err(_) if self.fails || points.iter().any(is_reason) => return None,
            Err(error) => error,
        };
        if points.iter().any(|p| p.fault == Some(Fault::Stop)) {
            // The program can have an error type of its own.
            let kind = error.downcast_ref::<Error>().map(Error::kind);
            return kind.filter(|kind| *kind != ErrorKind::Stopped).map(|kind| {
                format!("was asked to stop, and ended with an error of the kind {kind:?}")
            });
        }
        Some(format!("failed without a reason: {error:?}"))
    }
}

/// What is wrong with the rows of a start that has ended.
fn wrong_rows(sim: &Sim, points: &[Point], process: &str) -> Option<String> {
    let start = sim
        .starts()
        .into_iter()
        .find(|start| start.process == process)?;
    // After an error of the store that is not passing, the engine may not be able to do more. And
    // after a wish to stop, it does not wait for a database that is away.
    let refused = |point: &Point| match point.fault {
        Some(Fault::FailBefore(cause) | Fault::FailAfter(cause)) => {
            cause != Cause::Passing && point.kind == Kind::Store
        }
        _ => false,
    };
    let was_stopped = points.iter().any(|p| p.fault == Some(Fault::Stop));
    if points.iter().any(refused) || was_stopped && sim.is_away() {
        return None;
    }
    let mut leases = sim.leases().into_iter();
    if let Some(lease) = leases.find(|lease| lease.owner != 0 && lease.start == start.start) {
        let (step, part) = (lease.step, lease.part);
        return Some(format!("has ended, and did not give {step}[{part}] back"));
    }
    let unended = start.ending.is_none();
    unended.then(|| "has ended, but its row does not say how".into())
}

/// Whether a start may end with any error because of what happened at this point.
fn is_reason(point: &Point) -> bool {
    match point.fault {
        Some(Fault::FailBefore(cause) | Fault::FailAfter(cause)) => {
            cause != Cause::Passing || point.kind != Kind::Store
        }
        Some(Fault::HangBefore | Fault::HangAfter) => point.kind != Kind::Store,
        _ => false,
    }
}

/// A fault that can be added to a case.
struct Next<'a> {
    start: usize,
    number: usize,
    fault: &'a Fault,
}

impl Next<'_> {
    fn to_case(&self, case: &Case) -> Case {
        let case = case.clone();
        case.fault(self.start, self.number, self.fault.clone())
    }
}

impl Found {
    fn add(&mut self, ran: Ran) {
        self.missed += ran.missed;
        let Some(failure) = ran.failure else {
            return;
        };
        self.failed += 1;
        let way = way(&failure.what);
        match self
            .failures
            .iter_mut()
            .find(|known| self::way(&known.what) == way)
        {
            Some(known) => known.cases += 1,
            None => self.failures.push(failure),
        }
    }
}

/// What was wrong, with a `#` in place of all numbers and lists of numbers.
fn way(what: &str) -> String {
    let mut way = String::new();
    for c in what.chars() {
        match c {
            '0'..='9' if way.ends_with('#') => {}
            '0'..='9' if way.ends_with("#, ") => way.truncate(way.len() - 2),
            '0'..='9' => way.push('#'),
            _ => way.push(c),
        }
    }
    way
}

/// How far apart to choose, to get at most `limit` out of `count`. It is a prime number, so that
/// it does not always meet the same kind of fault.
fn stride(count: usize, limit: usize) -> usize {
    let is_prime = |n: &usize| {
        let mut smaller = (2..*n).take_while(|d| d * d <= *n);
        !smaller.any(|d| n.is_multiple_of(d))
    };
    match count.div_ceil(limit.max(1)) {
        0 | 1 => 1,
        least => (least..)
            .find(is_prime)
            .expect("there is always another one"),
    }
}

fn message(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().cloned();
    let text = text.or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string));
    text.unwrap_or_else(|| "a panic without a message".into())
}
