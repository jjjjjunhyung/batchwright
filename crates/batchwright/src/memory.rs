//! Keeps the runs of jobs in the memory of the program, without any database.
//!
//! This is for tests of a job, and for jobs that nobody has to carry on after a crash. Everything else is as with a database:
//! chunks, parts, bad items, tries, limits. But the next program knows nothing of the runs of this one, so a job that was
//! killed begins from the beginning, and only processes that share a database can share a run. In a test the process of a job can die and be
//! started again all the same: see the module `testing`, behind the feature of this name.
//!
//! ```
//! use batchwright::memory::{Memory, MemoryTx};
//! use batchwright::{Cx, Job, Result, pages};
//! use std::sync::{Arc, Mutex};
//!
//! /// Squares the numbers up to 95.
//! async fn job(cx: Cx<MemoryTx>, squares: Arc<Mutex<Vec<i64>>>) -> Result<()> {
//!     let page = async |after: Option<i64>| Ok((after.unwrap_or(0) + 1..=95).take(20).collect());
//!     let numbers = cx.step("square").read(pages("number", page, |number| *number));
//!     let numbers = numbers.chunks(10).max_rejects(1).map(async |number| match number {
//!         13 => Err("13 brings bad luck".into()),
//!         number => Ok(number * number),
//!     });
//!     numbers.write(async |tx, chunk| {
//!         let (chunk, squares) = (chunk.to_vec(), Arc::clone(&squares));
//!         tx.on_commit(move || squares.lock().unwrap().extend(chunk));
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
//! let (store, squares) = (Memory::new(), Arc::default());
//! let report = Job::new("squares", 1).run(&store, async |cx| job(cx, Arc::clone(&squares)).await).await.unwrap();
//! assert_eq!(report.steps[0].counts.rejected, 1);
//! assert_eq!(squares.lock().unwrap().len(), 94);
//! # });
//! ```

use crate::step::INSIDE;
use crate::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Finished, Fut, Inside, Opened, Other,
    Reject, RejectInfo, RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId, StepInfo,
    Store, TAKEN_OUT, Take, Totals, Unfinished, VANISHED_LIMIT, Work, WorkInfo, host, is_inside,
    left_in_doubt, noted_file,
};
use crate::{Error, ErrorKind, Result};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt;
use std::future::ready;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::task::yield_now;
use tokio::time::Instant;

/// Keeps the runs until it and its clones are dropped.
#[doc(alias("ResourcelessJobRepository", "in_memory", "mock"))]
#[derive(Clone, Default)]
pub struct Memory(Arc<Mutex<Tables>>);

/// A transaction of [`Memory`].
pub struct MemoryTx {
    at_the_end: Vec<Box<dyn FnOnce() + Send>>,
    /// How much of this was there at the savepoint, if there is one.
    savepoint: Option<usize>,
}

impl MemoryTx {
    /// Does this when the transaction is committed, and never if it is not. It happens together with the save, so nobody
    /// sees one without the other. What a writer has given it in a call that came to nothing is forgotten, because an item was
    /// [`bad`](crate::bad) for example.
    ///
    /// It must not take long or panic, and cannot use the [`Memory`].
    pub fn on_commit(&mut self, work: impl FnOnce() + Send + 'static) {
        self.at_the_end.push(Box::new(work));
    }
}

impl fmt::Debug for MemoryTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MemoryTx({} things to do)", self.at_the_end.len())
    }
}

impl fmt::Debug for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Memory({} runs)", self.tables().runs.len())
    }
}

/// All runs, by their numbers.
#[derive(Default)]
struct Tables {
    last_run: i64,
    runs: BTreeMap<i64, Run>,
}

struct Run {
    job: String,
    key: String,
    round: u32,
    state: State,
    params: Option<Value>,
    created: Moment,
    ended: Option<Moment>,
    unblocked: Option<Moment>,
    /// In the order they began.
    starts: Vec<Start>,
    steps: BTreeMap<Arc<str>, Step>,
    rejects: Vec<RejectInfo>,
}

#[derive(Clone, PartialEq)]
enum State {
    Open,
    Completed(Value),
    Abandoned,
}

/// A time of the clock that the leases go by, and what other people call it.
#[derive(Clone, Copy)]
struct Moment {
    at: Instant,
    time: SystemTime,
}

struct Start {
    start: i64,
    host: String,
    began: Moment,
    seen: Moment,
    until: Instant,
    stop: bool,
    ended: Option<Moment>,
    ending: Option<&'static str>,
    failure: Option<String>,
    /// What it has done for its steps.
    works: Vec<WorkInfo>,
}

struct Step {
    /// How many steps were begun before it.
    number: usize,
    created: Moment,
    failure: Option<String>,
    renamed_to: Option<String>,
    parts: Vec<Part>,
    /// The parts that are not done. There can be 100,000 of them, and nobody looks at all of them to take one. These have no
    /// owner, and none has vanished.
    fresh: BTreeSet<i32>,
    /// The others.
    used: BTreeSet<i32>,
}

#[derive(Default)]
struct Part {
    input: Value,
    seq: i64,
    source: Option<Value>,
    settings: Option<Value>,
    position: Option<Value>,
    sending: Option<Value>,
    counts: Counts,
    output: Option<Value>,
    done: bool,
    saved: Option<Moment>,
    /// Who may save. It stays when the part is given back, until somebody else takes it.
    owner: i64,
    lease: Lease,
}

#[derive(Default)]
struct Lease {
    /// 0 for nobody.
    owner: i64,
    start: i64,
    until: Option<Instant>,
    taken: u32,
    vanished: i32,
    /// How often something was saved for the part and inside of it when it was taken.
    seq: i64,
}

impl Moment {
    fn now() -> Self {
        Moment {
            at: Instant::now(),
            time: SystemTime::now(),
        }
    }
}

impl Lease {
    /// Whether somebody has it now.
    fn is_owned(&self) -> bool {
        self.owner != 0 && self.until.is_some_and(|until| until >= Instant::now())
    }

    /// How many owners in a row vanished without having saved anything, for one that takes the part now (R13).
    fn vanished_for(&self, owner: i64, saves: i64) -> i32 {
        match self.owner {
            _ if saves > self.seq => 0,
            last if last == 0 || last == owner => self.vanished,
            _ => self.vanished + 1,
        }
    }
}

impl Start {
    fn is_alive(&self) -> bool {
        self.ended.is_none() && self.until >= Instant::now()
    }

    /// How long ago it was heard of last.
    fn silence(&self) -> Duration {
        let ended = self.ended.map_or(self.seen.at, |ended| ended.at);
        ended.max(self.seen.at).elapsed()
    }

    fn info(&self) -> StartInfo {
        StartInfo {
            start: self.start,
            host: self.host.clone(),
            began_at: self.began.time,
            seen_at: self.seen.time,
            ended_at: self.ended.map(|ended| ended.time),
            is_alive: self.is_alive(),
            ending: self.ending.map(Into::into),
            failure: self.failure.clone(),
            steps: vec![],
        }
    }

    /// The same with what it has done, in the order in which it came to the steps.
    fn info_with_steps(&self) -> StartInfo {
        let mut steps = self.works.clone();
        steps.sort_by(|a, b| (a.began_at, &a.step).cmp(&(b.began_at, &b.step)));
        StartInfo {
            steps,
            ..self.info()
        }
    }

    /// Writes down what it has done for a step. It has come to the step when it did so the first time.
    fn note(&mut self, work: &Work) {
        let now = SystemTime::now();
        let ago = |time: Duration| now.checked_sub(time).unwrap_or(now);
        let info = WorkInfo {
            step: work.step.to_string(),
            began_at: ago(work.began),
            seen_at: now,
            ended_at: work.ended.map(ago),
            ending: work.ending.map(Into::into),
            failure: work.failure.clone(),
            parts: work.parts,
            counts: work.counts,
            times: work.times,
        };
        match self.works.iter_mut().find(|its| its.step == info.step) {
            Some(known) => {
                let began_at = known.began_at;
                *known = WorkInfo { began_at, ..info };
            }
            None => self.works.push(info),
        }
    }
}

impl Step {
    fn is_done(&self) -> bool {
        self.fresh.is_empty() && self.used.is_empty()
    }

    fn done(&self) -> Done {
        let mut counts = Counts::default();
        for part in &self.parts {
            counts += part.counts;
        }
        let output = match &self.parts[..] {
            [only] => only.output.clone(),
            _ => None,
        };
        Done {
            output: output.unwrap_or_default(),
            counts,
            failure: self.failure.clone(),
            renamed_to: self.renamed_to.clone(),
        }
    }

    fn part(&mut self, part: i32) -> Option<&mut Part> {
        self.parts.get_mut(usize::try_from(part).ok()?)
    }

    /// Notes that a part has another owner, or none. It is among those that are looked at one by one, unless nothing is known
    /// against it.
    fn sort(&mut self, part: i32) {
        let Some(row) = self.part(part) else {
            return;
        };
        let (is_done, is_fresh) = (row.done, row.lease.owner == 0 && row.lease.vanished == 0);
        self.fresh.remove(&part);
        self.used.remove(&part);
        match (is_done, is_fresh) {
            (true, _) => false,
            (_, true) => self.fresh.insert(part),
            (_, false) => self.used.insert(part),
        };
    }

    /// The items of the parts that are left that are in doubt, each with its part.
    fn in_doubt(&self) -> Result<Vec<(i32, Reject)>, Error> {
        let mut in_doubt = vec![];
        for &number in self.fresh.iter().chain(&self.used) {
            if let Some(note) = &self.parts[number as usize].sending {
                let left = left_in_doubt(note)?.into_iter();
                in_doubt.extend(left.map(|reject| (number, reject)));
            }
        }
        Ok(in_doubt)
    }

    /// Ends what is left of a step that has failed.
    fn fail(&mut self, failure: &str, in_doubt: &[(i32, Reject)]) {
        self.failure = Some(failure.to_owned());
        let mut open = std::mem::take(&mut self.fresh);
        open.append(&mut self.used);
        for number in open {
            if let Some(part) = self.part(number) {
                (part.owner, part.lease.owner, part.done) = (0, 0, true);
                part.sending = None;
            }
        }
        for (number, _) in in_doubt {
            if let Some(part) = self.part(*number) {
                part.counts.in_doubt += 1;
            }
        }
    }
}

/// What the names of the steps inside of a part begin with.
fn within(step: &str, part: i32) -> String {
    format!("{step}[{part}]{INSIDE}")
}

impl Run {
    fn new(job: &str, key: &str, round: u32) -> Self {
        Run {
            job: job.into(),
            key: key.into(),
            round,
            state: State::Open,
            params: None,
            created: Moment::now(),
            ended: None,
            unblocked: None,
            starts: vec![],
            steps: BTreeMap::new(),
            rejects: vec![],
        }
    }

    fn is_open(&self) -> bool {
        self.state == State::Open
    }

    /// Whether the run knows the start, and that has not ended.
    fn is_at_work(&self, start: i64) -> bool {
        let mut starts = self.starts.iter();
        starts.any(|s| s.start == start && s.ended.is_none())
    }

    /// The steps whose names begin with this.
    fn steps_with<'a>(&'a self, start: &'a str) -> impl Iterator<Item = (&'a Arc<str>, &'a Step)> {
        let all = self
            .steps
            .range::<str, _>((std::ops::Bound::Included(start), std::ops::Bound::Unbounded));
        all.take_while(move |(name, _)| name.starts_with(start))
    }

    /// The step and those inside of its parts.
    fn names_in(&self, step: &str) -> Vec<Arc<str>> {
        let begins = format!("{step}[");
        let itself = self.steps.get_key_value(step).map(|(name, _)| name);
        let inside = self.steps_with(&begins).map(|(name, _)| name);
        let inside = inside.filter(|name| is_inside(name, step));
        itself.into_iter().chain(inside).cloned().collect()
    }

    /// Ends a step without a result, with those inside of it that are not done (R4). Nothing changes if that is not possible.
    fn end_step(&mut self, step: &str, failure: &str) -> Result<(), Error> {
        let now = SystemTime::now();
        let names = self.names_in(step).into_iter();
        let undone = names.filter(|name| !self.steps[name].is_done());
        let undone = undone.map(|name| Ok((self.steps[&name].in_doubt()?, name)));
        for (in_doubt, name) in undone.collect::<Result<Vec<_>, Error>>()? {
            if let Some(step) = self.steps.get_mut(&name) {
                step.fail(failure, &in_doubt);
            }
            let rejects = in_doubt
                .iter()
                .map(|(part, reject)| reject_info(&name, *part, reject, now));
            self.rejects.extend(rejects);
        }
        Ok(())
    }

    /// The names of the steps that are not done, of those whose names begin with `within`, in the order they were begun. After them
    /// those of `begun` that are not there (R4).
    fn undone(&self, within: &str, begun: &[String]) -> Vec<String> {
        let undone = self.steps_with(within).filter(|(_, step)| !step.is_done());
        let mut undone: Vec<_> = undone
            .map(|(name, step)| (step.number, name.to_string()))
            .collect();
        undone.sort();
        let gone = begun.iter().filter(|name| !self.is_there(name));
        undone
            .into_iter()
            .map(|(_, name)| name)
            .chain(gone.cloned())
            .collect()
    }

    /// Those of these steps that are not done, or not there (R12).
    fn lost(&self, seen: &[String]) -> Vec<String> {
        let is_done = |name: &&String| self.is_there(name) && self.steps[&***name].is_done();
        seen.iter().filter(|name| !is_done(name)).cloned().collect()
    }

    /// Whether there is a step that the run calls like this.
    fn is_there(&self, name: &str) -> bool {
        let step = self.steps.get(name);
        step.is_some_and(|step| step.renamed_to.is_none())
    }

    /// How often something was saved for a part and the steps inside of it.
    fn saves(&self, step: &str, part: i32) -> i64 {
        let own = self
            .steps
            .get(step)
            .and_then(|s| s.parts.get(part as usize));
        let within = within(step, part);
        let inside = self.steps_with(&within).flat_map(|(_, step)| &step.parts);
        own.into_iter().chain(inside).map(|part| part.seq).sum()
    }

    fn end(&mut self, state: State) {
        self.state = state;
        self.ended = Some(Moment::now());
    }

    /// Frees all leases of which this is true.
    fn free(&mut self, is_free: impl Fn(&mut Lease) -> bool) {
        for step in self.steps.values_mut() {
            for part in std::mem::take(&mut step.used) {
                if let Some(row) = step.part(part) {
                    if is_free(&mut row.lease) {
                        row.lease.owner = 0;
                    }
                }
                step.sort(part);
            }
        }
    }
}

impl Tables {
    /// The highest round of a run and its number.
    fn latest(&mut self, job: &str, key: &str) -> Option<(i64, &mut Run)> {
        let rounds = self
            .runs
            .iter_mut()
            .filter(|(_, run)| run.job == job && run.key == key);
        rounds
            .max_by_key(|(_, run)| run.round)
            .map(|(number, run)| (*number, run))
    }

    /// The same for an operator, to whom a run that is not there is an error.
    fn known(&mut self, job: &str, key: &str) -> Result<(i64, &mut Run), Error> {
        let missing = || misuse(format!("there is no run `{key}` of `{job}`"));
        self.latest(job, key).ok_or_else(missing)
    }

    /// The same for one that has to be open.
    fn known_open(&mut self, job: &str, key: &str) -> Result<&mut Run, Error> {
        match self.known(job, key)? {
            (_, run) if run.is_open() => Ok(run),
            _ => Err(misuse(format!("the run `{key}` of `{job}` is not open"))),
        }
    }

    fn insert(&mut self, run: Run) -> i64 {
        self.last_run += 1;
        self.runs.insert(self.last_run, run);
        self.last_run
    }

    fn step(&mut self, at: &StepId) -> Option<&mut Step> {
        self.runs.get_mut(&at.run)?.steps.get_mut(&at.step)
    }

    /// The part with this owner number.
    fn owned(&mut self, owner: i64) -> Option<(&mut Step, i32)> {
        let steps = self
            .runs
            .values_mut()
            .flat_map(|run| run.steps.values_mut());
        steps.into_iter().find_map(|step| {
            let is_its = |part: &&i32| step.parts[**part as usize].lease.owner == owner;
            let part = *step.used.iter().find(is_its)?;
            Some((step, part))
        })
    }

    fn open(
        &mut self,
        (job, key): (&str, &str),
        params: &Value,
        (start, lease, alone): (i64, Duration, bool),
    ) -> Opened {
        let run = match self.latest(job, key) {
            Some((run, _)) => run,
            None => self.insert(Run::new(job, key, 1)),
        };
        // It can be there from an earlier round, in which it has done nothing.
        for (_, other) in self.runs.iter_mut().filter(|(number, _)| **number != run) {
            other.starts.retain(|s| s.start != start);
        }
        let found = self
            .runs
            .get_mut(&run)
            .expect("it was found or made just now");
        let mut opened = Opened {
            run,
            state: match &found.state {
                State::Open => RunState::Open,
                State::Completed(value) => RunState::Completed(value.clone()),
                State::Abandoned => RunState::Abandoned,
            },
            params: found.params.get_or_insert_with(|| params.clone()).clone(),
            other: None,
            totals: match &found.state {
                State::Completed(_) => found.totals(),
                _ => Totals::default(),
            },
        };
        let mut alive = found.starts.iter().filter(|s| s.is_alive());
        if !found.is_open() || alive.any(|s| s.start == start) {
            return opened;
        }
        let (now, others) = (Moment::now(), found.starts.iter().filter(|s| s.is_alive()));
        if let Some(other) = others.max_by_key(|s| s.seen.at).filter(|_| alone) {
            let since = other.seen.at.duration_since(found.created.at);
            opened.other = Some(Other {
                host: other.host.clone(),
                heard: since.as_nanos() as i64,
                left: other.until.duration_since(now.at),
            });
            return opened;
        }
        // Its lease was over before it has asked again.
        if let Some(known) = found.starts.iter_mut().find(|s| s.start == start) {
            (known.seen, known.until) = (now, now.at + lease);
            return opened;
        }
        found.starts.push(Start {
            start,
            host: host(),
            began: now,
            seen: now,
            until: now.at + lease,
            stop: false,
            ended: None,
            ending: None,
            failure: None,
            works: vec![],
        });
        opened
    }

    fn finish(
        &mut self,
        run: i64,
        start: i64,
        ending: &Ending,
        begun: &[String],
    ) -> Result<Finished> {
        let run = self.runs.get_mut(&run);
        let run = run.filter(|run| run.starts.iter().any(|s| s.start == start));
        let (name, failure) = match ending {
            Ending::Completed(_) | Ending::AlreadyCompleted => ("completed", None),
            Ending::Stopped(why) => ("stopped", why.clone()),
            Ending::Failed(why) => ("failed", Some(why.clone())),
            Ending::Refused(why) => ("refused", Some(why.clone())),
        };
        let run = match (ending, run) {
            (Ending::Completed(_), None) => {
                let what = "the run does not know this start";
                return Err(Error::new(ErrorKind::Database, what).into());
            }
            (_, None) => return Ok(Finished::Ended),
            (_, Some(run)) => run,
        };
        if let Ending::Completed(value) = ending {
            match run.state {
                State::Abandoned => {
                    return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
                }
                State::Completed(_) => {}
                State::Open => {
                    let undone = run.undone("", begun);
                    if !undone.is_empty() {
                        return Ok(Finished::Undone(undone));
                    }
                    run.end(State::Completed(value.clone()));
                }
            }
        }
        run.free(|lease| lease.start == start);
        if let Some(start) = run.starts.iter_mut().find(|s| s.start == start) {
            (start.ended, start.ending) = (Some(Moment::now()), Some(name));
            start.failure = failure;
        }
        Ok(match ending {
            Ending::Completed(_) => Finished::Completed(run.totals()),
            _ => Finished::Ended,
        })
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
        let Some(run) = self.runs.get_mut(&at.run) else {
            return vec![];
        };
        let lost = run.lost(seen);
        let is_its = |around: &Claim| {
            let step = run.steps.get(&around.at.step);
            let part = step.and_then(|step| step.parts.get(around.part as usize));
            part.is_some_and(|part| !part.done && part.lease.owner == around.owner)
        };
        let may_split = run.is_open() && run.is_at_work(start) && around.is_none_or(is_its);
        if !lost.is_empty() || !may_split || run.steps.contains_key(&at.step) {
            return lost;
        }
        if run.takes_names(&at.step, formerly) {
            run.begin(&at.step, inputs, None);
        }
        vec![]
    }

    fn take(
        &mut self,
        at: &StepId,
        (start, owner, lease): (i64, i64, Duration),
        except: &[i32],
        seen: &[String],
    ) -> Take {
        let Some(run) = self.runs.get(&at.run).filter(|run| run.is_at_work(start)) else {
            return Take::Closed;
        };
        let step = run.steps.get(&at.step);
        if let Some(step) = step.filter(|step| step.is_done()) {
            return Take::Done(step.done());
        }
        if !run.is_open() {
            return Take::Closed;
        }
        let Some(step) = step else {
            return Take::NotSplit;
        };
        let mut best = None;
        let (mut others, mut given_up) = (false, vec![]);
        for part in step.used.iter().copied() {
            let row = &step.parts[part as usize].lease;
            let (is_mine, saves) = (row.owner == owner, run.saves(&at.step, part));
            let (vanished, is_unwanted) = (row.vanished_for(owner, saves), except.contains(&part));
            let is_owned = row.is_owned() && !is_mine;
            let is_lost = row.vanished_for(0, saves) >= VANISHED_LIMIT;
            if !is_owned && !is_unwanted && vanished < VANISHED_LIMIT {
                best = best.into_iter().chain([(!is_mine, vanished, part)]).min();
            }
            others |= is_owned || !(is_unwanted || is_lost);
            if is_lost && !is_owned && !is_unwanted {
                given_up.push(part);
            }
        }
        let fresh = step.fresh.iter().find(|part| !except.contains(part));
        let fresh = fresh.map(|part| (true, 0, *part));
        let best = best.into_iter().chain(fresh).min();
        if best.is_none() && !others {
            return Take::Left(given_up);
        }
        let lost = run.lost(seen);
        if !lost.is_empty() {
            return Take::Undone(lost);
        }
        match best {
            Some((_, vanished, part)) => self.give(at, part, (start, owner, lease), vanished),
            None => Take::Wait,
        }
    }

    /// Makes a part the one of this owner.
    fn give(
        &mut self,
        at: &StepId,
        part: i32,
        (start, owner, lease): (i64, i64, Duration),
        vanished: i32,
    ) -> Take {
        let saves = self
            .runs
            .get(&at.run)
            .map_or(0, |run| run.saves(&at.step, part));
        let Some(step) = self.step(at) else {
            return Take::NotSplit;
        };
        let parts = step.parts.len();
        let Some(row) = step.part(part) else {
            return Take::NotSplit;
        };
        let mut claim = Claim::new(at.clone(), part, owner);
        claim.seq = row.seq;
        claim.input = row.input.clone();
        claim.source.clone_from(&row.source);
        claim.settings.clone_from(&row.settings);
        claim.position.clone_from(&row.position);
        claim.sending.clone_from(&row.sending);
        claim.counts = row.counts;
        claim.lease = lease * 2_u32.pow(vanished.unsigned_abs());
        claim.parts = i32::try_from(parts).unwrap_or(i32::MAX);
        claim.saves = saves;
        row.lease.taken += u32::from(row.lease.owner != owner);
        claim.again = row.lease.taken > 1;
        row.owner = owner;
        (row.lease.owner, row.lease.start) = (owner, start);
        (row.lease.vanished, row.lease.seq) = (vanished, saves);
        row.lease.until = Some(Instant::now() + claim.lease);
        step.sort(part);
        Take::Part(claim)
    }

    /// Whether the owner still has the part, whatever it has saved.
    fn has(&mut self, claim: &Claim) -> bool {
        let part = self.step(&claim.at).and_then(|step| step.part(claim.part));
        part.is_some_and(|part| part.owner == claim.owner)
    }

    fn save(&mut self, claim: &Claim, save: &Save) -> Result<(), CommitError> {
        let run = self.runs.get_mut(&claim.at.run);
        let run = run.ok_or(CommitError::NotOwner)?;
        let part = run.steps.get(&claim.at.step);
        let part = part.and_then(|step| step.parts.get(claim.part as usize));
        let is_next = |part: &Part| (part.owner, part.seq + 1) == (claim.owner, save.seq);
        if !part.is_some_and(is_next) {
            return Err(CommitError::NotOwner);
        }
        if let Some(Inside { within, begun }) = &save.inside {
            let undone = run.undone(within, begun);
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        let step = run.steps.get_mut(&claim.at.step);
        let step = step.ok_or(CommitError::NotOwner)?;
        let part = step.part(claim.part).ok_or(CommitError::NotOwner)?;
        let now = Moment::now();
        part.seq = save.seq;
        part.position = save.position.clone().or(part.position.take());
        part.source = save.source.clone().or(part.source.take());
        part.settings = save.settings.clone().or(part.settings.take());
        part.sending.clone_from(&save.sending);
        part.counts += save.counts;
        part.output = save.output.clone().or(part.output.take());
        (part.done, part.saved) = (save.done, Some(now));
        if save.done {
            part.lease.owner = 0;
        }
        step.sort(claim.part);
        let rejects = save.rejects.iter();
        let rejects =
            rejects.map(|reject| reject_info(&claim.at.step, claim.part, reject, now.time));
        run.rejects.extend(rejects);
        Ok(())
    }

    fn beat(&mut self, start: i64, lease: Duration, owners: &[(i64, Duration)]) -> Beat {
        let (mut beat, now) = (Beat::default(), Moment::now());
        let mut starts = self.runs.values_mut().flat_map(|run| &mut run.starts);
        if let Some(start) = starts.find(|s| s.start == start) {
            (start.seen, start.until) = (now, now.at + lease);
            beat.stop = start.stop;
        }
        for (owner, lease) in owners {
            match self.owned(*owner) {
                Some((step, part)) => step.parts[part as usize].lease.until = Some(now.at + *lease),
                None => beat.lost.push(*owner),
            }
        }
        beat
    }

    fn drop_step(&mut self, job: &str, key: &str, step: &str) -> Result<(), Error> {
        let run = self.known_open(job, key)?;
        let its = run.names_in(step);
        let is_owned = |name: &Arc<str>| {
            let step = &run.steps[name];
            let mut used = step.used.iter();
            used.any(|part| step.parts[*part as usize].lease.is_owned())
        };
        let why = match run.steps.get(step).filter(|_| run.is_there(step)) {
            None => "is not one of them",
            Some(step) if step.is_done() => "is done",
            _ if its.iter().any(is_owned) => "has a part on which somebody works",
            _ => return run.end_step(step, TAKEN_OUT),
        };
        let what = format!(
            "of the steps of the run `{key}` of `{job}`, `{step}` cannot be taken out: it {why}"
        );
        Err(misuse(what))
    }
}

impl Run {
    /// Makes the older names of a step into other names for it. If the run knows it by one of them, it changes nothing and returns
    /// `false` (R8).
    fn takes_names(&mut self, name: &str, formerly: &[String]) -> bool {
        let is_known = |old: &Step| match &old.renamed_to {
            Some(its) => its != name && !formerly.contains(its),
            None => true,
        };
        let mut old = formerly.iter().filter_map(|name| self.steps.get(&**name));
        if old.any(is_known) {
            return false;
        }
        for old in formerly {
            if !self.steps.contains_key(&**old) {
                self.begin(old, &[], None).renamed_to = Some(name.into());
            }
        }
        true
    }

    fn begin(&mut self, name: &str, inputs: &[Value], failure: Option<&str>) -> &mut Step {
        let number = self.steps.values().map(|step| step.number + 1).max();
        let parts = inputs.iter().map(|input| Part {
            input: input.clone(),
            ..Part::default()
        });
        let parts: Vec<_> = parts.collect();
        let step = Step {
            number: number.unwrap_or(0),
            created: Moment::now(),
            failure: failure.map(Into::into),
            renamed_to: None,
            fresh: (0..).take(parts.len()).collect(),
            used: BTreeSet::new(),
            parts,
        };
        let name: Arc<str> = name.into();
        self.steps.insert(Arc::clone(&name), step);
        self.steps.get_mut(&name).expect("it is there")
    }

    fn info(&self, number: i64) -> RunInfo {
        let (state, value) = match &self.state {
            State::Open => ("open", None),
            State::Completed(value) => ("completed", Some(value.clone())),
            State::Abandoned => ("abandoned", None),
        };
        let starts = || self.starts.iter();
        // The last of those that are at work. If there is none, all of them are the same in this.
        let last = starts().enumerate().max_by_key(|(number, start)| {
            let seen = start.is_alive().then_some(start.seen.at);
            (seen, *number)
        });
        RunInfo {
            run: number,
            job: self.job.clone(),
            key: self.key.clone(),
            round: self.round,
            state: state.into(),
            params: self.params.clone(),
            value,
            created_at: self.created.time,
            ended_at: self.ended.map(|ended| ended.time),
            unblocked_at: self.unblocked.map(|unblocked| unblocked.time),
            last_start: last.map(|(_, start)| start.info()),
            at_work: starts().filter(|start| start.is_alive()).count() as u64,
            starts: self.starts.len() as u64,
            counts: self.counts(),
            left_out: self.left_out(),
        }
    }

    /// What was read and written by the steps at the top, and how many items were set aside. Those that a step inside of a part has set
    /// aside are not among the counts of the step at the top if the job goes on without that one.
    fn counts(&self) -> Counts {
        let mut counts = Counts::default();
        let at_the_top = self.steps.iter().filter(|(name, _)| !name.contains(INSIDE));
        for (_, step) in at_the_top {
            counts += step.done().counts;
        }
        let in_doubt = self
            .rejects
            .iter()
            .filter(|reject| reject.kind == "doubt")
            .count();
        counts.in_doubt = in_doubt as u64;
        counts.rejected = (self.rejects.len() - in_doubt) as u64;
        counts
    }

    fn left_out(&self) -> u64 {
        let failed = self.steps.values().filter(|step| step.failure.is_some());
        failed.count() as u64
    }

    fn totals(&self) -> Totals {
        Totals {
            counts: self.counts(),
            left_out: self.left_out(),
        }
    }

    /// Whether it is one of those that somebody asks for.
    fn is_like(&self, query: &RunQuery) -> bool {
        let is_idle = |time: Duration| {
            // One that was refused has not worked.
            let mut starts = self.starts.iter().filter(|s| s.ending != Some("refused"));
            self.created.at.elapsed() >= time
                && starts.all(|start| !start.is_alive() && start.silence() >= time)
        };
        let has_ended = |time: Duration| self.ended.is_some_and(|ended| ended.at.elapsed() > time);
        let is_completed = matches!(self.state, State::Completed(_));
        let is_unclean = || is_completed && !(self.rejects.is_empty() && self.left_out() == 0);
        let was_completed = |time: Duration| {
            is_completed && self.ended.is_some_and(|ended| ended.at.elapsed() <= time)
        };
        query.of_job().is_none_or(|job| self.job == job)
            && query.of_key().is_none_or(|key| self.key == key)
            && (!query.is_open() || self.is_open())
            && query.idle_for().is_none_or(is_idle)
            && (!query.is_unclean() || is_unclean())
            && query.completed_for().is_none_or(was_completed)
            && query.ended_for().is_none_or(has_ended)
    }

    fn step_info(&self, name: &str, step: &Step) -> StepInfo {
        let given_up = |part: &&i32| {
            let lease = &step.parts[**part as usize].lease;
            !lease.is_owned() && lease.vanished_for(0, self.saves(name, **part)) >= VANISHED_LIMIT
        };
        let used = || step.used.iter();
        let file = |part: &i32| noted_file(*part, step.parts[*part as usize].sending.as_ref()?);
        StepInfo {
            step: name.into(),
            parts: step.parts.len() as u64,
            done: (step.parts.len() - step.fresh.len() - step.used.len()) as u64,
            owned: used()
                .filter(|part| step.parts[**part as usize].lease.is_owned())
                .count() as u64,
            given_up: used().filter(given_up).map(|part| *part as usize).collect(),
            counts: step.done().counts,
            files: step.used.union(&step.fresh).filter_map(file).collect(),
            failure: step.failure.clone(),
            created_at: step.created.time,
            saved_at: step
                .parts
                .iter()
                .filter_map(|part| Some(part.saved?.time))
                .max(),
        }
    }
}

fn reject_info(step: &str, part: i32, reject: &Reject, created_at: SystemTime) -> RejectInfo {
    RejectInfo {
        step: step.into(),
        part: part as usize,
        position: reject.position.clone(),
        kind: reject.kind.into(),
        reason: reject.reason.clone(),
        item: reject.item.clone(),
        created_at,
    }
}

fn misuse(what: String) -> Error {
    Error::new(ErrorKind::Misuse, what)
}

impl Memory {
    /// Without any runs.
    pub fn new() -> Self {
        Self::default()
    }

    /// What the tables of a database would have, for the tests of this crate.
    #[doc(hidden)]
    pub fn rows(&self, table: &str) -> Vec<Value> {
        let tables = self.tables();
        let steps = || {
            let runs = tables.runs.iter();
            runs.flat_map(|(run, all)| all.steps.iter().map(move |(name, step)| (*run, name, step)))
        };
        let parts = || {
            steps().flat_map(|(run, _, step)| (0..).zip(&step.parts).map(move |part| (run, part)))
        };
        match table {
            "run" => {
                let rows = tables.runs.iter().map(|(run, row)| {
                    let counts = row.counts();
                    json!({
                        "run": run, "key": row.key, "unblocked_at": row.unblocked.map(|at| at.time), "read": counts.read,
                        "written": counts.written, "rejected": counts.rejected, "in_doubt": counts.in_doubt, "left_out": row.left_out(),
                    })
                });
                rows.collect()
            }
            "start" => {
                let rows = tables.runs.iter().flat_map(|(run, row)| row.starts.iter().map(move |start| (run, start)));
                let rows = rows.map(|(run, row)| {
                    let seen_at = row.seen.time.duration_since(SystemTime::UNIX_EPOCH);
                    json!({
                        "run": run, "start": row.start, "seen_at": seen_at.unwrap_or_default().as_secs_f64(),
                        "ending": row.ending, "failure": row.failure,
                    })
                });
                rows.collect()
            }
            "step" => steps().map(|(run, name, _)| json!({ "run": run, "step": **name })).collect(),
            "part" => parts()
                .map(|(run, (part, row))| {
                    json!({ "run": run, "part": part, "input": row.input, "done": row.done, "sending": row.sending })
                })
                .collect(),
            "lease" => parts()
                .filter(|(_, (_, row))| !row.done)
                .map(|(run, (part, _))| json!({ "run": run, "part": part }))
                .collect(),
            "reject" => {
                let rows = tables.runs.iter().flat_map(|(run, row)| row.rejects.iter().map(move |reject| (run, reject)));
                let rows = rows.map(|(run, row)| {
                    json!({
                        "run": run, "step": row.step, "part": row.part, "position": row.position, "kind": row.kind,
                        "reason": row.reason, "item": row.item,
                    })
                });
                rows.collect()
            }
            "work" => {
                let starts = tables.runs.iter().flat_map(|(run, row)| row.starts.iter().map(move |start| (run, start)));
                let rows = starts.flat_map(|(run, row)| row.works.iter().map(move |work| (run, row.start, work)));
                rows.map(|(run, start, work)| json!({ "run": run, "start": start, "step": work.step })).collect()
            }
            _ => vec![],
        }
    }

    fn tables(&self) -> MutexGuard<'_, Tables> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Does something, and lets others go first. A job that waits for nothing else would keep the thread to itself.
    fn with<'a, T: Send>(&'a self, work: impl FnOnce(&mut Tables) -> T + Send + 'a) -> Fut<'a, T> {
        Box::pin(async {
            yield_now().await;
            work(&mut self.tables())
        })
    }
}

impl Store for Memory {
    type Tx = MemoryTx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        self.with(move |tables| Ok(tables.open((job, key), params, (start, lease, alone))))
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        self.with(move |tables| tables.finish(run, start, ending, begun))
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        self.with(move |tables| {
            let Some(run) = tables.runs.get(&run) else {
                return Ok(vec![]);
            };
            let undone = run.undone(within, begun).into_iter();
            let undone = undone.filter(|step| !step[within.len()..].contains(INSIDE));
            let undone = undone.map(|name| {
                let step = run.steps.get(name.as_str());
                let is_owned = |step: &Step| {
                    let mut used = step.used.iter();
                    used.any(|part| step.parts[*part as usize].lease.is_owned())
                };
                Unfinished {
                    owned: step.is_some_and(is_owned),
                    step: name,
                }
            });
            Ok(undone.collect())
        })
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        self.with(move |tables| {
            let run = tables.runs.get(&run).into_iter();
            let steps = run.flat_map(|run| run.steps_with(within));
            let steps = steps.filter(|(name, _)| !name[within.len()..].contains(INSIDE));
            Ok(steps.map(|(name, _)| name.to_string()).take(10).collect())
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
        self.with(move |tables| Ok(tables.split(at, start, inputs, around, seen, formerly)))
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
        self.with(move |tables| Ok(tables.take(at, (start, owner, lease), except, seen)))
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        self.with(move |tables| {
            let step = tables.step(at).filter(|step| step.is_done());
            Ok(step.map(|step| step.done()))
        })
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        self.with(move |tables| {
            let parts = tables.step(at).into_iter().flat_map(|step| &step.parts);
            Ok(parts.map(|part| part.counts.rejected).sum())
        })
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        self.with(move |tables| {
            let run = tables.runs.get_mut(&at.run);
            let Some(run) = run.filter(|run| run.is_open() && run.is_at_work(start)) else {
                return Ok(());
            };
            match run.steps.get(&at.step).map(Step::is_done) {
                Some(true) => {}
                Some(false) => run.end_step(&at.step, failure)?,
                None if run.takes_names(&at.step, formerly) => {
                    run.begin(&at.step, &[], Some(failure));
                }
                None => {}
            }
            Ok(())
        })
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        self.with(move |tables| Ok(tables.beat(start, lease, owners)))
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        self.with(move |tables| {
            let starts = tables.runs.get_mut(&run).into_iter();
            let mut starts = starts.flat_map(|run| &mut run.starts);
            let start = starts.find(|its| its.start == start && its.ended.is_none());
            if let Some(start) = start {
                work.iter().for_each(|work| start.note(work));
            }
            Ok(())
        })
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        self.with(move |tables| {
            if let Some((step, part)) = tables.owned(owner) {
                step.parts[part as usize].lease.owner = 0;
                step.sort(part);
            }
            Ok(())
        })
    }

    fn begin<'a>(&'a self, _: &'a Claim) -> Fut<'a, Result<MemoryTx>> {
        Box::pin(ready(Ok(MemoryTx {
            at_the_end: vec![],
            savepoint: None,
        })))
    }

    fn has_savepoints(&self) -> bool {
        true
    }

    fn savepoint<'a>(&'a self, tx: &'a mut MemoryTx) -> Fut<'a, Result<(), CommitError>> {
        tx.savepoint = Some(tx.at_the_end.len());
        Box::pin(ready(Ok(())))
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut MemoryTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        let Some(savepoint) = tx.savepoint else {
            let what = misuse("the transaction has no savepoint".into());
            return Box::pin(ready(Err(CommitError::Refused(what.into()))));
        };
        tx.at_the_end.truncate(savepoint);
        self.check(tx, claim)
    }

    fn check<'a>(
        &'a self,
        _: &'a mut MemoryTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        self.with(move |tables| match tables.has(claim) {
            true => Ok(()),
            false => Err(CommitError::NotOwner),
        })
    }

    fn commit<'a>(
        &'a self,
        tx: MemoryTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        self.with(move |tables| {
            tables.save(claim, save)?;
            for work in tx.at_the_end {
                work();
            }
            Ok(())
        })
    }

    fn rollback<'a>(&'a self, tx: MemoryTx) -> Fut<'a, ()> {
        drop(tx);
        Box::pin(ready(()))
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        self.with(move |tables| {
            let part = tables
                .step(&claim.at)
                .and_then(|step| step.part(claim.part));
            Ok(match part {
                Some(part) if part.owner == claim.owner => match part.seq >= seq {
                    true => Settled::Saved,
                    false => Settled::NotSaved,
                },
                _ => Settled::NotOwner,
            })
        })
    }

    fn cause(&self, _: &(dyn StdError + 'static)) -> Option<Cause> {
        None // It has no errors of its own.
    }

    /// There is nothing to make.
    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        Box::pin(ready(Ok(())))
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        Box::pin(ready(Ok(SystemTime::now())))
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Box::pin(ready(Ok(())))
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.with(move |tables| {
            let (_, run) = tables.known(job, key)?;
            match run.state {
                State::Completed(_) => {
                    let what = format!("the run `{key}` of `{job}` is completed");
                    return Err(misuse(what));
                }
                State::Open => run.end(State::Abandoned),
                State::Abandoned => {}
            }
            run.free(|_| true);
            for step in run.steps.values_mut() {
                step.parts
                    .iter_mut()
                    .filter(|part| !part.done)
                    .for_each(|part| part.owner = 0);
            }
            Ok(())
        })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.with(move |tables| {
            let (_, run) = tables.known(job, key)?;
            if run.is_open() {
                let what = format!(
                    "the run `{key}` of `{job}` is open, and its next start goes on with it. To begin it anew all the \
                     same, give it up with `abandon` first"
                );
                return Err(misuse(what));
            }
            let round = run.round + 1;
            tables.insert(Run::new(job, key, round));
            Ok(())
        })
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.with(move |tables| {
            let (_, run) = tables.known(job, key)?;
            run.unblocked = Some(Moment::now());
            run.free(|lease| {
                let is_free = !lease.is_owned();
                if is_free {
                    lease.vanished = 0;
                }
                is_free
            });
            Ok(())
        })
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        self.with(move |tables| {
            let run = tables.known_open(job, key)?;
            let mut asked = 0;
            for start in run.starts.iter_mut().filter(|start| start.is_alive()) {
                start.stop = true;
                asked += 1;
            }
            Ok(asked)
        })
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        self.with(move |tables| tables.drop_step(job, key, step))
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        self.with(move |tables| {
            let runs = tables.runs.iter().rev();
            let runs = runs.filter(|(_, run)| run.is_like(query));
            let runs = runs.take(query.most() as usize);
            Ok(runs.map(|(number, run)| run.info(*number)).collect())
        })
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        self.with(move |tables| {
            Ok(tables
                .latest(job, key)
                .map(|(number, run)| run.info(number)))
        })
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        self.with(move |tables| {
            let run = tables.runs.get(&run).into_iter();
            let starts = run.flat_map(|run| run.starts.iter().rev());
            let starts = starts.take(limit as usize).map(Start::info_with_steps);
            Ok(starts.collect())
        })
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        self.with(move |tables| {
            let Some(run) = tables.runs.get(&run) else {
                return Ok(vec![]);
            };
            let steps = run.steps.iter();
            let steps = steps.filter(|(_, step)| step.renamed_to.is_none());
            let mut steps: Vec<_> = steps.collect();
            steps.sort_by_key(|(_, step)| step.number);
            let steps = steps.into_iter();
            Ok(steps
                .map(|(name, step)| run.step_info(name, step))
                .collect())
        })
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        self.with(move |tables| {
            let rejects = tables
                .runs
                .get(&run)
                .into_iter()
                .flat_map(|run| &run.rejects);
            let rejects = rejects.skip(usize::try_from(skip).unwrap_or(usize::MAX));
            Ok(rejects.take(limit as usize).cloned().collect())
        })
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        self.with(move |tables| {
            let before = tables.runs.len();
            let is_old = |run: &Run| run.ended.is_some_and(|at| at.at.elapsed() > ended);
            tables.runs.retain(|_, run| !is_old(run));
            Ok((before - tables.runs.len()) as u64)
        })
    }
}
