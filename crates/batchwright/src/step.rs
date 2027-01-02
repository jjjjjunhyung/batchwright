//! Steps, and the parts a step can be split into.

use crate::chunk::{Keep, Reading};
use crate::error::{Error, ErrorKind, OfStep, Result};
use crate::held::{AtWork, Held, Tried, Use, lost};
use crate::json::stored;
use crate::log::{debug, display, info, warn};
use crate::progress::{Phase, Tally, ending_of};
use crate::shared::{
    Clock, GO_ON, Pauses, Settings, Shared, list, lock, millis, names, pause, stopped,
};
use crate::source::Source;
use crate::steps::{Entered, Kind};
use crate::store::{Claim, Counts, Done, Inside, Save, StepId, Take, Unfinished, VANISHED_LIMIT};
use futures_util::future::join_all;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::ops::RangeInclusive;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Between the name of a part and that of a step inside of it: `files[3] > load`.
pub(crate) const INSIDE: &str = " > ";

/// How long a new step waits for the program to come to one that was left open (R8).
const PATIENCE_FOR_OTHERS: Duration = Duration::from_secs(10);

/// What a job gets to work with. `Tx` is the transaction of the database.
///
/// It keeps nothing for later starts. They find what the steps have [returned](Step::run), and nothing else.
#[doc(alias("ExecutionContext", "context"))]
pub struct Cx<Tx: Send + 'static>(pub(crate) Arc<Shared<Tx>>);

impl<Tx: Send + 'static> Clone for Cx<Tx> {
    fn clone(&self) -> Self {
        Cx(Arc::clone(&self.0))
    }
}

impl<Tx: Send + 'static> fmt::Debug for Cx<Tx> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cx")
            .field("run", &self.0.run)
            .finish_non_exhaustive()
    }
}

impl<Tx: Send + 'static> Cx<Tx> {
    /// The number of the run, as it is in the tables.
    pub fn run(&self) -> i64 {
        self.0.run
    }

    /// A step of the run. It is done once, however often the run is started, and no two
    /// steps have the same name. One that failed can be tried again in the same start, by coming
    /// to the same name once more. It goes on after what was saved.
    ///
    /// Before a step begins, the database is asked whether the steps that this start has seen done still
    /// are, except those inside of parts (R12). So for thousands of things take one step with
    /// [`parts`](Step::parts), and not a step for each.
    #[doc(alias("StepBuilder", "checkpoint"))]
    pub fn step(&self, name: impl Into<String>) -> Step<Tx> {
        Step {
            shared: Arc::clone(&self.0),
            settings: self.0.settings,
            within: String::new(),
            around: None,
            name: name.into(),
            formerly: vec![],
            before: vec![],
        }
    }

    /// Does something in each start that comes to it, and in each process (R36). That is for what does not last from one start to the next,
    /// such as a token that is good for an hour, or a look whether there is enough space on the disk.
    ///
    /// Code outside of steps is called as often. But this is [tried](crate::Job::patience) again after a [`passing`](crate::passing)
    /// error, has the time of the [`stall_limit`](crate::Job::stall_limit), is not begun after the wish to stop, and has a place of its own
    /// in the log and in the [history](crate::store::Store::starts).
    ///
    /// It is no step: nothing of it is kept, and its result can be anything. If the job goes on after its error, the run can be completed.
    /// Others may be at work at the same time, so it must not change anything that they use. It is not called if the run is
    /// completed already, because then the function of the job is not.
    ///
    /// Its name has to be another one than those of the steps.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result};
    /// # async fn get_token() -> Result<String> { Ok(String::new()) }
    /// # async fn send(token: &str) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let token = cx.each_start("token", get_token).await?;
    /// cx.step("send").run(async |_again| send(&token).await).await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias("allow_start_if_complete", "always"))]
    pub async fn each_start<T, W>(&self, name: impl Into<String>, work: W) -> Result<T, Error>
    where
        W: AsyncFn() -> Result<T>,
    {
        let (shared, name) = (&self.0, name.into());
        shared.check_name(&name)?;
        let at = StepId {
            run: shared.run,
            step: name.into(),
        };
        let step = &*at.step;
        let Some(mut entered) = shared.steps.enter(Kind::EachStart, "", &at.step, None) else {
            return Err(shared.misuse(format!("two steps are called `{step}`")));
        };
        let error = |kind, what: String| {
            let what = format!("`{step}`, which each start does, {what}");
            Error::new(kind, what).placed()
        };
        let mut worked = match shared.stop.is_set() {
            true => Err(stopped()),
            false => {
                info!(step, "what each start does begins");
                entered.begins();
                let (_busy, _called) = (shared.busy(), entered.calls());
                let what = || format!("`{step}`, which each start does, failed");
                let writes = (&*entered.tally, Phase::Write);
                let works = shared.persist(writes, shared.patience(), what, work);
                let limit = shared.settings.stall_limit;
                let clock = Clock::new(limit);
                tokio::select! {
                    biased;
                    () = shared.over.wait() => {
                        Err(error(ErrorKind::Lost, "was left behind".into()))
                    }
                    () = clock.over() => {
                        let what = format!("did not return for {limit:?}, which is the `stall_limit`");
                        Err(error(ErrorKind::Stalled, what))
                    }
                    worked = works => worked,
                }
            }
        };
        if let Err(e) = worked {
            shared.panicked_in(&e, std::iter::once(Arc::clone(&at.step)));
            worked = Err(shared.obey(&at, e).await);
        }
        let (how, failure) = ending_of(shared, worked.as_ref().err());
        let elapsed_ms = millis(entered.elapsed());
        match &failure {
            None if worked.is_ok() => info!(step, elapsed_ms, "what each start does is done"),
            None => {}
            Some(error) => warn!(step, error, "what each start does has failed"),
        }
        if worked.is_ok() {
            entered.passed();
        }
        entered.ends((how, failure));
        shared.tell(Some(step), None, Some(how), || entered.tally.take_new());
        worked
    }

    /// Lets the job go on without a step that has failed (R4). `error` is the one that the step has returned.
    ///
    /// From now on the step counts as done, and the run can be completed. What it has saved stays, and what is left of it
    /// is not done any more. When a later start comes to the step, it fails with the same reason at once, and this does nothing
    /// more. So the job takes the same way again.
    ///
    /// Only for a step that has failed because of its work: a function returned an error, too many items were set aside, nothing
    /// was saved for too long, or it was given up. Any other error comes back, such as one about a database that is away
    /// or the wish to stop, because the next start does the step. So does one that came after all of the work was done, and there
    /// is an error if another process has done the step meanwhile. The next start then goes on after it.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # #[derive(serde::Deserialize)] struct Price { id: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let prices = cx.step("prices").read(csv::<Price>("prices.csv"));
    /// if let Err(error) = prices.write(async |tx, prices| Ok(())).await {
    ///     let why = format!("{error:?}");
    ///     cx.go_on_without(error).await?;
    ///     cx.step("tell somebody").run(async |_again| {
    ///         println!("there are no new prices today: {why}");
    ///         Ok(())
    ///     }).await?;
    /// }
    /// # Ok(()) }
    /// ```
    #[doc(alias("allow_failure", "continue_on_error", "ignore_error"))]
    pub async fn go_on_without(&self, error: Error) -> Result<(), Error> {
        let shared = &self.0;
        // It can also be one of another job that this one has started.
        let step = error.step().filter(|step| step.start == shared.start);
        let Some(OfStep {
            at,
            formerly,
            is_settled,
            is_done,
            ..
        }) = step
        else {
            if !error.is_about_the_work() {
                return Err(error);
            }
            let what = "`go_on_without` is for an error with which a step of this start has ended";
            return Err(shared.misuse(what.into()).because(error));
        };
        if is_settled {
            return Ok(());
        }
        if !error.is_about_the_work() || is_done || shared.steps.is_done(&at.step) {
            return Err(error);
        }
        let failure = shared.reason(&error);
        let store = &shared.store;
        let fail = || store.fail(&at, shared.start, &failure, &formerly);
        shared.insist(shared.stubborn(), GO_ON, fail).await?;
        // Another process may have been faster, either way.
        let (what, done) = ("find out whether a step is done", || shared.store.done(&at));
        let done = shared.insist(shared.stubborn(), what, done).await?;
        let done = match done {
            Some(done) if done.renamed_to.is_some() => {
                return Err(is_renamed(&at.step, &done).because(error));
            }
            Some(done) if done.failure.is_some() => done,
            Some(_) => {
                let what = "has done meanwhile what this one has failed to do, so the job cannot go on without it";
                let what = format!("step `{}`: another process {what}", at.step);
                return Err(Error::new(ErrorKind::Lost, what).because(error));
            }
            None if formerly.is_empty() => {
                let what =
                    "the run is not open any more, so the job cannot go on without a step of it";
                return Err(Error::new(ErrorKind::Abandoned, what).because(error));
            }
            None => {
                let what = "another version of the program has begun it under an older name meanwhile, or the run is not open any \
                            more, so the job cannot go on without it";
                let what = format!("step `{}`: {what}", at.step);
                return Err(Error::new(ErrorKind::Lost, what).because(error));
            }
        };
        warn!(
            step = &*at.step,
            failure = done.failure,
            "the job goes on without a step that has failed"
        );
        shared.steps.failed(&at.step, &done);
        Ok(())
    }

    /// Whether the start was asked to stop, for a function that works for long inside of
    /// one step. The engine itself looks between any two chunks.
    ///
    /// To end early, the function returns an error of the kind [`Stopped`](ErrorKind::Stopped).
    /// With any other one the start would count as failed, and with `Ok` the step as done.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Error, ErrorKind, Result};
    /// # async fn a_little() {}
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// cx.step("tidy up").run(async |_again| {
    ///     for _ in 0..1000 {
    ///         if cx.stopping() {
    ///             return Err(Error::new(ErrorKind::Stopped, "asked to stop").into());
    ///         }
    ///         a_little().await;
    ///     }
    ///     Ok(())
    /// }).await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias("is_cancelled", "should_stop"))]
    pub fn stopping(&self) -> bool {
        let is_set = self.0.stop.is_set();
        self.0.told.fetch_or(is_set, Relaxed);
        is_set
    }
}

/// A step that is about to begin. Made by [`Cx::step`] and [`Part::step`].
#[must_use = "a step does nothing until one of its functions is called and awaited"]
pub struct Step<Tx: Send + 'static> {
    shared: Arc<Shared<Tx>>,
    settings: Settings,
    /// What the full name begins with, for a step inside of a part.
    within: String,
    around: Option<Arc<Held<Tx>>>,
    name: String,
    /// The full names it had before.
    formerly: Vec<String>,
    before: Vec<String>,
}

impl<Tx: Send + 'static> fmt::Debug for Step<Tx> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Step({}{})", self.within, self.name)
    }
}

impl<Tx: Send + 'static> Step<Tx> {
    /// Says that this step was put in before another one, which an earlier start may have
    /// begun already.
    ///
    /// Without this, a step that is new to the run does not begin while such a step is not
    /// done, because it could be the same one under a new name.
    pub fn before(mut self, name: &str) -> Self {
        self.before.push(format!("{}{name}", self.within));
        self
    }

    /// Says that this step had another name in an earlier version of the program. A run that has begun it under that name goes on
    /// with it, and keeps the name (R8). It can be left out once no such run is open any more.
    ///
    /// In any other run the step has its new name. If a process with the earlier version is still at work there, or comes later,
    /// it cannot begin the step under the old one: it gets an error of the kind [`Changed`](ErrorKind::Changed). So the work of the
    /// step is not done twice while one version takes the place of the other.
    ///
    /// [The guide](crate::guide::running#changing-a-job-while-a-run-is-open) has everything else that can change.
    #[doc(alias("rename", "renamed_from"))]
    pub fn formerly(mut self, name: &str) -> Self {
        self.formerly.push(format!("{}{name}", self.within));
        self
    }

    /// How long a part of this step may go on without saving anything before the step fails. As long as that of the
    /// [`job`](crate::Job::stall_limit) unless set, or as that of the step around it.
    ///
    /// Inside of a part it cannot be longer than there. While nothing is saved here, nothing is saved for that part either.
    #[doc(alias("time_limit", "timeout"))]
    pub fn stall_limit(mut self, limit: Duration) -> Self {
        self.settings.stall_limit = limit;
        self
    }

    /// How long a passing error of a function of this step is tried again. As long as in the whole
    /// [`job`](crate::Job::patience) unless set, or as in the step around it. If the database is away, that of the job counts.
    #[doc(alias("max_elapsed_time", "retry_timeout"))]
    pub fn patience(mut self, patience: Duration) -> Self {
        self.settings.patience = patience;
        self
    }

    /// How long to wait before a function of this step is called again that has returned a [`passing`](crate::passing) error. As
    /// long as in the whole [`job`](crate::Job::pauses) unless set, or as in the step around it.
    #[doc(alias("backoff", "exponential_backoff", "retry_delay"))]
    pub fn pauses(mut self, pauses: RangeInclusive<Duration>) -> Self {
        self.settings.pauses = Pauses::new(pauses);
        self
    }

    /// Does something and keeps what it returned. **At least once**: a process can die after
    /// the work and before the note about it.
    ///
    /// The function is told whether the work may have been done already, by an earlier process or
    /// by a try before this one. For work in the database there is [`tx`](Self::tx), which does it
    /// exactly once.
    ///
    /// A run is not completed while one of its steps is not done, even if the job goes on after the
    /// error. If a step may fail, see [`Cx::go_on_without`].
    ///
    /// If the work computes for longer than the [`lease`](crate::Job::lease) without waiting for
    /// anything, the program needs a runtime with more than one thread. Otherwise nothing renews
    /// the lease, and another process begins the same work.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result};
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let day: String = cx.step("day").run(async |_again| Ok(std::fs::read_to_string("day.txt")?)).await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias("at_least_once", "idempotent", "tasklet"))]
    pub async fn run<T, W>(self, work: W) -> Result<T, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFn(bool) -> Result<T>,
    {
        run(self.begin()?, work).await
    }

    /// Does something in a transaction and keeps what it returned. **Exactly once**: the
    /// transaction also marks the step as done.
    ///
    /// The function is called again if the transaction lost against another one, so it must
    /// not change anything outside of it. It must not end it, either, and never let it wait for
    /// longer than the [`lease`](crate::Job::lease) between two statements. What a function
    /// commits itself stays, whatever becomes of the step.
    ///
    /// If a statement may fail, do it in a savepoint, such as `tx.begin()` of sqlx makes. After an error PostgreSQL does
    /// nothing more in a transaction, and MongoDB ends it, so nothing could be saved in it if the function goes on. MySQL and MariaDB
    /// only undo this one statement, and save what the function has done before and after it.
    #[doc(alias("exactly_once", "tasklet", "transaction"))]
    pub async fn tx<T, W>(self, work: W) -> Result<T, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFn(&mut Tx) -> Result<T>,
    {
        tx(self.begin()?, work).await
    }

    /// Reads items, to be written or sent in chunks.
    #[doc(alias("chunk", "reader"))]
    pub fn read<S: Source>(self, source: S) -> Reading<Tx, S, Keep> {
        Reading::new(Target::Step(self), source)
    }

    /// Splits the step into parts that can be worked on at the same time, here and in other
    /// processes.
    ///
    /// The function returns the input of each part. It is called when the run comes to the
    /// step for the first time, and again after a [`passing`](crate::passing) error. Later starts
    /// use the split that was stored then. If two processes come to a new step at the same moment,
    /// both can call it, so it must not change anything.
    ///
    /// [The guide](crate::guide::table_to_table#parts) splits a table by ranges of its key.
    #[doc(alias("parallel", "partition", "partitioner", "shard"))]
    pub fn parts<I, F>(self, split: F) -> Parts<Tx, I, F>
    where
        F: AsyncFn() -> Result<Vec<I>>,
    {
        Parts {
            step: self,
            split,
            most_rejects: None,
            input: PhantomData,
        }
    }

    fn begin(self) -> Result<Work<Tx>, Error> {
        let Step {
            shared,
            settings,
            within,
            around,
            name,
            formerly,
            before,
        } = self;
        let old = formerly.iter().map(|old| &old[within.len()..]);
        for name in [&*name].into_iter().chain(old) {
            shared.check_name(name)?;
        }
        if settings.stall_limit.is_zero() {
            let what = format!("step `{within}{name}`: `stall_limit(0)` would end it at once");
            return Err(shared.misuse(what));
        }
        if let Some(what) = settings.pauses.problem() {
            return Err(shared.misuse(format!("step `{within}{name}`: {what}")));
        }
        if let Some(around) = &around {
            let limit = around.settings.stall_limit;
            if settings.stall_limit > limit {
                let what = format!(
                    "step `{within}{name}`: its `stall_limit` is longer than the {limit:?} of the step around it, which would \
                     end first. Set it there as well"
                );
                return Err(shared.misuse(what));
            }
            around.use_for(Use::Steps)?;
        }
        let at = StepId {
            run: shared.run,
            step: format!("{within}{name}").into(),
        };
        let inside = around.as_ref().map(|around| &around.tally);
        let entered = shared.steps.enter(Kind::Step, &within, &at.step, inside);
        let Some(entered) = entered else {
            return Err(shared.misuse(format!("two steps are called `{}`", at.step)));
        };
        // This start has found an old name of it before.
        let is_known = *entered.name != *at.step;
        let mut formerly = if is_known { vec![] } else { formerly };
        // It can have got its first name back.
        formerly.retain(|old| **old != *at.step);
        let at = StepId {
            step: Arc::clone(&entered.name),
            ..at
        };
        Ok(Work::Step(Box::new(Begun {
            shared,
            settings,
            at,
            within,
            around,
            formerly,
            before,
            entered,
            split: false,
            says_it_begins: AtomicBool::new(false),
            says_it_waits: AtomicBool::new(false),
            is_waiting: AtomicBool::new(false),
            has_asked: AtomicBool::new(false),
            most_rejects: None,
            losses: Mutex::default(),
        })))
    }
}

/// A step the program is in.
pub(crate) struct Begun<Tx: Send + 'static> {
    shared: Arc<Shared<Tx>>,
    settings: Settings,
    at: StepId,
    within: String,
    around: Option<Arc<Held<Tx>>>,
    formerly: Vec<String>,
    before: Vec<String>,
    entered: Entered,
    /// Whether it is one that the job splits.
    split: bool,
    /// Whether it has said that it begins.
    says_it_begins: AtomicBool,
    /// Whether it has said that it waits for others, since the last part that it got.
    says_it_waits: AtomicBool,
    /// Whether one of its workers waits for others and measures how long.
    is_waiting: AtomicBool,
    /// Whether the database was asked for a part of it.
    has_asked: AtomicBool,
    /// How many items all of its parts together may set aside, if that is limited.
    most_rejects: Option<u64>,
    /// How often in a row each part was lost, and how much was saved for it at that time.
    losses: Mutex<BTreeMap<i32, (i32, i64)>>,
}

enum Taken<Tx: Send + 'static> {
    /// This start wants no more of them.
    Nothing,
    NotSplit,
    Part(Arc<Held<Tx>>),
    Done(Done),
    Left(Vec<i32>),
}

/// What the run knows about a step when the program comes to it.
enum Found<Tx: Send + 'static> {
    Part(Taken<Tx>),
    Nothing,
    /// It has begun one of its old names by now.
    OldName,
}

impl<Tx: Send + 'static> Begun<Tx> {
    fn error(&self, kind: ErrorKind, what: impl fmt::Display) -> Error {
        Error::new(kind, format!("step `{}`{what}", self.at.step)).placed()
    }

    /// Whether this start has nothing to do with the step any more, because the part around it is gone or the start is
    /// over (R11).
    fn is_left(&self) -> bool {
        let around = self.around.as_ref();
        self.shared.over.is_set() || around.is_some_and(|around| around.is_left())
    }

    /// Ends when this is so. If the job still waits for the step, it is cut off here together with the part around it. An
    /// error would come too early: a step beside this one can be in the middle of a save (R14).
    async fn left(&self) -> Error {
        let around = async {
            match &self.around {
                Some(around) => around.left().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = self.shared.over.wait() => {}
            () = around => {}
        }
        let what = " was left behind: the part around it is gone, or the start is over";
        self.error(ErrorKind::Lost, what)
    }

    /// For what the step does before it has a part. After that the part itself is watched.
    async fn unless_left<T>(
        &self,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        tokio::select! {
            biased;
            error = self.left() => Err(error),
            worked = work => worked,
        }
    }

    /// Takes a part that is not one of these, or waits until there is one or none is left. Without a list this start wants none.
    async fn take(&self, except: impl Fn() -> Option<Vec<i32>>) -> Result<Taken<Tx>, Error> {
        let (stop, longest) = (
            &self.shared.stop,
            Duration::from_secs(1).min(self.shared.settings.lease / 8),
        );
        let mut time = longest / 50;
        loop {
            if stop.is_set() {
                return Err(stopped());
            }
            if self.is_left() {
                return Err(self.left().await);
            }
            let Some(others) = except() else {
                return Ok(Taken::Nothing);
            };
            let seen = self.shared.steps.seen_done(&self.within);
            let is_first = !self.has_asked.swap(true, Relaxed);
            match self.shared.take(&self.at, others, seen).await? {
                Take::NotSplit => return Ok(Taken::NotSplit),
                Take::Part(claim) => {
                    self.says_it_waits.store(false, Relaxed);
                    self.say_what_it_takes(&claim);
                    let (around, whole) = (self.around.clone(), !self.split);
                    let (settings, most) = (self.settings, self.most_rejects);
                    let tally = Tally::inside(Some(&self.entered.tally));
                    let held = Held::new(&self.shared, settings, most, around, whole, claim, tally);
                    // All of this can have changed while the database answered.
                    if !stop.is_set() && !self.is_left() && except().is_some() {
                        self.entered.tally.takes_a_part();
                        return Ok(Taken::Part(Arc::new(held)));
                    }
                    held.give_back().await;
                    continue;
                }
                Take::Done(done) => {
                    if is_first {
                        self.entered.was_done();
                    }
                    return Ok(Taken::Done(done));
                }
                Take::Left(given_up) => return Ok(Taken::Left(given_up)),
                Take::Closed => {
                    let what = ": the run is not open any more. It was given up, another process completed it, or the \
                                database has lost it";
                    return Err(self.error(ErrorKind::Abandoned, what));
                }
                Take::Undone(steps) => return Err(self.comes_after(&steps)),
                Take::Wait if time == longest => self.say_that_it_waits(),
                Take::Wait => {}
            }
            self.wait(time).await;
            time = (time * 2).min(longest);
        }
    }

    /// Waits before it asks again. This is time in which others work, unless this start works on the step itself. If several workers wait
    /// at the same time, it is the time of one.
    async fn wait(&self, time: Duration) {
        let is_ours = self.shared.works_on(&self.at.step);
        let waits = !is_ours && !self.is_waiting.swap(true, Relaxed);
        let measured = waits.then(|| self.entered.tally.measure(Phase::Wait));
        pause(time, Some(&self.shared.stop)).await;
        if measured.is_some() {
            self.is_waiting.store(false, Relaxed);
        }
    }

    /// For whoever watches the job. What is done inside of parts is only said on a lower level, because there can be thousands of them.
    fn say_that_it_begins(&self) {
        if self.says_it_begins.swap(true, Relaxed) {
            return;
        }
        self.entered.begins();
        let step = &*self.at.step;
        match self.around {
            None => info!(step, "a step begins"),
            Some(_) => debug!(step, "a step begins"),
        }
    }

    /// For whoever watches the job (R32). It can be a dead process, and then nothing happens for a while.
    fn say_that_it_waits(&self) {
        // As long as this start works on a part itself, that is what it waits for.
        let step = &*self.at.step;
        if self.shared.works_on(step) || self.says_it_waits.swap(true, Relaxed) {
            return;
        }
        let lease = self.shared.settings.lease;
        info!(
            step,
            lease_ms = millis(lease),
            "waits for another process. If that is dead, this takes {lease:?}, or longer if it was not the first one"
        );
    }

    /// The same for a part.
    fn say_what_it_takes(&self, claim: &Claim) {
        self.say_that_it_begins();
        let (step, part) = (&*self.at.step, claim.part);
        let position = claim.position.as_ref();
        let position = position.map(|position| self.shared.shown(position));
        let position = position.as_ref().map(display);
        if claim.lease > self.shared.settings.lease {
            let lease_ms = millis(claim.lease);
            warn!(
                step,
                part,
                position,
                lease_ms,
                "goes on with a part whose processes vanish before they save anything"
            );
        } else if claim.again {
            info!(
                step,
                part, position, "goes on with a part that was begun before"
            );
        } else {
            debug!(step, part, "takes a part");
        }
    }

    /// The name under which the run has begun this step, if it is one of the old ones (R8).
    async fn old_name(&self) -> Result<Option<Arc<str>>, Error> {
        let shared = &self.shared;
        let open = shared.unfinished(&self.within, &[]).await?;
        let is_open = |name: &str| open.iter().any(|step| step.step == name);
        // Without what is only another name of a step. If it is one that this program does not know, that is where the step is.
        let is_known =
            |its: &String| **its == *self.at.step || self.formerly.iter().any(|name| name == its);
        let is_done = async |name: &str| {
            let at = StepId {
                run: self.at.run,
                step: name.into(),
            };
            let done = || shared.store.done(&at);
            let done = shared.call("find out whether a step is done", done).await?;
            match done {
                Some(done) if done.renamed_to.as_ref().is_some_and(|its| !is_known(its)) => {
                    Err(is_renamed(name, &done))
                }
                done => Ok(done.is_some_and(|done| done.renamed_to.is_none())),
            }
        };
        if is_open(&self.at.step) || is_done(&self.at.step).await? {
            return Ok(None);
        }
        for name in &self.formerly {
            if is_open(name) || is_done(name).await? {
                return Ok(Some(name.as_str().into()));
            }
        }
        Ok(None)
    }

    /// Goes on under the old name, if the run has begun the step under one. Returns whether it is so.
    async fn find_name(&mut self) -> Result<bool, Error> {
        if self.formerly.is_empty() {
            return Ok(false);
        }
        let Some(name) = self.unless_left(self.old_name()).await? else {
            return Ok(false);
        };
        if !self
            .shared
            .steps
            .rename(&self.within, &mut self.entered, &name)
        {
            let what = format!("two steps are called `{name}`, which one of them was `formerly`");
            return Err(self.shared.misuse(what));
        }
        debug!(
            step = &*name,
            now = &*self.at.step,
            "goes on under the old name"
        );
        self.at.step = name;
        self.formerly.clear();
        Ok(true)
    }

    /// What a step says that has failed before, if the job has gone on without it (R4).
    fn failed_before(&self, failure: &str) -> Error {
        let what = format!(" has failed before, and the job went on without it: {failure}");
        self.error(ErrorKind::Function, what)
            .of_step(self.this(true))
    }

    fn this(&self, is_settled: bool) -> OfStep {
        OfStep {
            at: self.at.clone(),
            formerly: self.formerly.clone(),
            start: self.shared.start,
            is_settled,
            is_done: false,
        }
    }

    /// Notes that the step is done, or says why it has failed, if the job has gone on without it.
    fn is_done(&mut self, done: &Done) -> Result<(), Error> {
        if done.renamed_to.is_some() {
            return Err(is_renamed(&self.at.step, done));
        }
        self.entered.done(done);
        let (step, counts) = (&*self.at.step, done.counts);
        if let Some(failure) = &done.failure {
            return Err(self.failed_before(failure));
        }
        let elapsed_ms = millis(self.entered.elapsed());
        let Counts {
            read,
            written,
            rejected,
            in_doubt,
        } = counts;
        let what = "the step is done";
        match (self.entered.was_done_before(), &self.around) {
            // Without the counts, because somebody has said them already.
            (true, _) => debug!(step, "the step was done before"),
            (false, None) => info!(
                step,
                read, written, rejected, in_doubt, elapsed_ms, "{what}"
            ),
            (false, Some(_)) => {
                debug!(
                    step,
                    read, written, rejected, in_doubt, elapsed_ms, "{what}"
                );
            }
        }
        Ok(())
    }

    /// Notes what has become of the step in this start, and tells whoever watches the job (R38). Not for a step that was done before,
    /// because this start has done nothing for it.
    fn ended<T>(&self, ended: &Result<T, Error>) {
        if self.entered.was_done_before() {
            return;
        }
        let ending = ending_of(&self.shared, ended.as_ref().err());
        let (step, how) = (&*self.at.step, ending.0);
        self.entered.ends(ending);
        let new = || self.entered.tally.take_new();
        self.shared.tell(Some(step), None, Some(how), new);
    }

    /// The end of a step with an error.
    async fn ends_with(&self, error: Error) -> Error {
        // The function that splits it has no part.
        let around = self.around.iter().flat_map(|around| around.and_around());
        let around = around.map(|held| &held.claim.at.step);
        let steps = std::iter::once(&self.at.step).chain(around);
        self.shared.panicked_in(&error, steps.map(Arc::clone));
        self.shared
            .obey(&self.at, error)
            .await
            .of_step(self.this(false))
    }

    /// The part of a step that is not split, or its result if there is nothing left to do.
    async fn only_part(&mut self) -> Result<Next<Tx>, Error> {
        let first = match self.find().await {
            Ok(Some(first)) => Ok(first),
            Ok(None) if self.shared.stop.is_set() => Err(stopped()),
            Ok(None) => self.split(&[Value::Null]).await,
            Err(e) => Err(e),
        };
        match first {
            Ok(Taken::Part(held)) if held.claim.parts != 1 || !held.claim.input.is_null() => {
                held.give_back().await;
                let what = format!(
                    " was split into {} parts when it began, and now it is not",
                    held.claim.parts
                );
                Err(self.error(ErrorKind::Changed, what))
            }
            Ok(Taken::Part(held)) => Ok(Next::Part(held)),
            Ok(Taken::Done(done)) => {
                self.is_done(&done)?;
                Ok(Next::Done(done))
            }
            Ok(Taken::Left(given_up)) => Err(self.ends_with(self.given_up(&given_up)).await),
            Ok(Taken::NotSplit | Taken::Nothing) => {
                Err(self.error(ErrorKind::Database, " has lost its part"))
            }
            Err(e) => Err(self.ends_with(e).await),
        }
    }

    /// Takes the first part, under the name that the run knows the step by. `None` if the step is new to the run, and nobody is in
    /// its way any more, so that it can be split.
    async fn find(&mut self) -> Result<Option<Taken<Tx>>, Error> {
        self.find_name().await?;
        loop {
            let found = self.unless_left(self.look()).await;
            // A process with an older program can have come to the step meanwhile, and even have completed the run.
            let is_here = match &found {
                Ok(Found::Part(Taken::Done(done))) => done.renamed_to.is_none(),
                Ok(found) => matches!(found, Found::Part(_)),
                Err(e) => ![ErrorKind::Changed, ErrorKind::Abandoned].contains(&e.kind()),
            };
            if !is_here && self.find_name().await? {
                continue;
            }
            match found? {
                Found::Part(taken) => return Ok(Some(taken)),
                Found::Nothing => return Ok(None),
                Found::OldName => {}
            }
        }
    }

    async fn look(&self) -> Result<Found<Tx>, Error> {
        let shared = &self.shared;
        // Since when another step has been left like that, and which one once this has been for too long.
        let mut left: Option<Instant> = None;
        let mut too_long: Option<String> = None;
        let (began, mut has_said) = (Instant::now(), false);
        loop {
            // Asked every time, because a process that is ahead of this one may do the step
            // meanwhile. Then it is not new, and what is open now is the step after it.
            let taken = self.take(|| Some(vec![])).await?;
            if !matches!(taken, Taken::NotSplit) {
                return Ok(Found::Part(taken));
            }
            let renamed = too_long.take();
            if let Some(other) = renamed.filter(|other| !shared.steps.reached(other)) {
                return Err(self.may_be_renamed(&other));
            }
            // An earlier start may have left another step open that this program has not come to.
            // It could be this one under its old name (R8).
            let looked = Instant::now();
            let mut open = shared.unfinished(&self.within, &[]).await?;
            open.retain(|other| {
                !shared.steps.reached(&other.step) && !self.before.contains(&other.step)
            });
            // A process with the older program can have come to it under its old name meanwhile.
            let is_this = |other: &Unfinished| self.formerly.contains(&other.step);
            if open.iter().any(is_this) {
                return Ok(Found::OldName);
            }
            // Somebody who works on it is about to finish it.
            let owned = open.iter().any(|other| other.owned);
            // Not of one that the program comes to at the same time (R32).
            let is_time = !has_said && began.elapsed() >= Duration::from_secs(1);
            if let Some(other) = open.first().filter(|_| is_time) {
                has_said = true;
                info!(
                    step = &*self.at.step,
                    other = other.step,
                    is_worked_on = owned,
                    "waits, because the run has begun another step that this start has not come to"
                );
            }
            match open.into_iter().next() {
                None => break,
                Some(_) if owned => left = None,
                Some(other) => {
                    // From the first such answer to the last question. Somebody may have had the step while the first one
                    // was on its way, and the last answer can be an old one when it comes.
                    let since = *left.get_or_insert_with(Instant::now);
                    if looked.saturating_duration_since(since) >= PATIENCE_FOR_OTHERS {
                        too_long = Some(other.step);
                        continue;
                    }
                }
            }
            let _waits = self.entered.tally.measure(Phase::Wait);
            if !pause(Duration::from_millis(200), Some(&shared.stop)).await {
                return Err(stopped());
            }
        }

        Ok(Found::Nothing)
    }

    /// Asks the function that splits the step, which has as much time as a part.
    async fn in_time(
        &self,
        split: impl Future<Output = Result<Vec<Value>, Error>>,
    ) -> Result<Vec<Value>, Error> {
        if self.shared.stop.is_set() {
            return Err(stopped());
        }
        let limit = self.settings.stall_limit;
        let clock = Clock::new(limit);
        tokio::select! {
            biased;
            // First, because the job can have put the function aside and come back to it later.
            () = clock.over() => {
                let what = format!(": the function that splits it did not return for {limit:?}, which is the `stall_limit`");
                Err(self.error(ErrorKind::Stalled, what))
            }
            inputs = split => inputs,
        }
    }

    /// Splits the step like this, and takes its first part. A process with an older program can have come to the step under its old
    /// name since we have looked, and even have completed the run. Then the store does nothing, and the step goes on under that
    /// one (R8).
    async fn split(&mut self, inputs: &[Value]) -> Result<Taken<Tx>, Error> {
        let shared = Arc::clone(&self.shared);
        let mut patience = shared.patience();
        loop {
            let first = self.unless_left(self.split_if_new(inputs)).await;
            let is_here = match &first {
                Ok(Taken::Done(done)) => done.renamed_to.is_none(),
                Ok(taken) => !matches!(taken, Taken::NotSplit),
                Err(e) => e.kind() != ErrorKind::Abandoned,
            };
            if is_here || self.formerly.is_empty() {
                return first;
            }
            if let Some(first) = self.find().await? {
                return Ok(first);
            }
            // What the other one has written just now can be there without being found yet.
            let what = " was begun under an old name, and cannot be found there";
            let error = || self.error(ErrorKind::Unavailable, what);
            patience.wait(error).await?;
        }
    }

    async fn split_if_new(&self, inputs: &[Value]) -> Result<Taken<Tx>, Error> {
        let shared = &self.shared;
        let around = self.around.as_ref().map(|around| &around.claim);
        let seen = shared.steps.seen_done(&self.within);
        // It can have taken long to find the parts, so this has all the time there is.
        let undone = shared
            .insist(shared.patience(), "split a step", || {
                let store = &shared.store;
                store.split(
                    &self.at,
                    shared.start,
                    inputs,
                    around,
                    &seen,
                    &self.formerly,
                )
            })
            .await?;
        if !undone.is_empty() {
            return Err(self.comes_after(&undone));
        }
        let taken = self.take(|| Some(vec![])).await?;
        if let (Taken::NotSplit, Some(around)) = (&taken, &self.around) {
            // Only who has the part around it can split a step inside of it.
            if let Err(e) = around.confirm().await {
                return Err(match e.kind() {
                    ErrorKind::Lost => self.left().await,
                    _ => e,
                });
            }
        }
        Ok(taken)
    }

    /// For steps that this start has seen done, and that are not done any more (R12).
    fn comes_after(&self, undone: &[String]) -> Error {
        let what = || {
            let (step, undone) = (&self.at.step, names(undone));
            format!("step `{step}` cannot be worked on, because step {undone} is not done")
        };
        self.shared.undone(undone, what)
    }

    fn may_be_renamed(&self, other: &str) -> Error {
        let own = &self.at.step;
        let what = format!(
            " is new to this run, but an earlier start left step `{other}` unfinished, and the program has not come \
             to it. If `{own}` is `{other}` under a new name, give it back the old one. If it was put in before it, \
             say so with `.before(\"{other}\")`. If the program does not have `{other}` any more, `drop_step` of the \
             store takes it out of this run"
        );
        self.error(ErrorKind::Changed, what)
    }

    /// Another process took a part from this start, which is nothing bad: it waits for the other
    /// one, or takes the part again. But if this happens again and again and nobody saves
    /// anything, something else is wrong, and it would go on like this for ever (R15).
    fn lost(&self, claim: &Claim) -> Result<(), Error> {
        let mut losses = lock(&self.losses);
        let (times, saves) = losses.entry(claim.part).or_insert((0, claim.saves));
        if *saves != claim.saves {
            (*times, *saves) = (0, claim.saves);
        }
        *times += 1;
        warn!(
            step = &*self.at.step,
            part = claim.part,
            "another process has the part now"
        );
        if *times < VANISHED_LIMIT {
            return Ok(());
        }
        let which = match self.split {
            true => format!(", part {}", claim.part),
            false => String::new(),
        };
        let what = format!(
            "{which}: it was taken from this start {times} times in a row, and nobody has saved anything in between. \
             Either the leases are not renewed, because the program keeps its thread busy for longer than a lease, or \
             the function changes the transaction so that nothing can be saved in it"
        );
        Err(self.error(ErrorKind::Database, what))
    }

    fn given_up(&self, parts: &[i32]) -> Error {
        let which = match self.split {
            true => format!(", part {}", list(parts)),
            false => String::new(),
        };
        let what = "the processes that worked on it vanished, one after another. Find out what kills them, and then \
                    allow it to be tried again with `unblock` of the store";
        self.error(ErrorKind::GivenUp, format!("{which}: {what}"))
    }
}

/// For a step that another version of the program has begun under a name that this one does not know (R8).
fn is_renamed(step: &str, done: &Done) -> Error {
    let its = done.renamed_to.as_deref().unwrap_or(step);
    let what = format!(
        "step `{step}` is called `{its}` in another version of the program, and the run goes on with that one. Start that \
         version again"
    );
    Error::new(ErrorKind::Changed, what).placed()
}

impl<Tx: Send + 'static> Shared<Tx> {
    fn check_name(&self, name: &str) -> Result<(), Error> {
        let has_length = (1..=200).contains(&name.len());
        if has_length && !name.contains(char::is_control) && !name.contains(INSIDE) {
            return Ok(());
        }
        let what = "the name of a step has 1 to 200 bytes, no control characters and no ` > `";
        Err(self.misuse(format!("{what}: {name:?}")))
    }

    pub async fn unfinished(
        &self,
        within: &str,
        begun: &[String],
    ) -> Result<Vec<Unfinished>, Error> {
        let unfinished = || self.store.unfinished(self.run, within, begun);
        self.call("look for steps that are not done", unfinished)
            .await
    }
}

/// What is worked on: a step that is not split, or a part of one that is.
pub(crate) enum Target<Tx: Send + 'static> {
    Step(Step<Tx>),
    Part(Arc<Held<Tx>>),
}

impl<Tx: Send + 'static> Target<Tx> {
    /// For the errors about it.
    pub fn name(&self) -> String {
        match self {
            Target::Step(step) => format!("step `{}{}`", step.within, step.name),
            Target::Part(held) => held.name(),
        }
    }

    pub fn begin(self) -> Result<Work<Tx>, Error> {
        match self {
            Target::Step(step) => step.begin(),
            Target::Part(held) => {
                held.use_for(Use::Work)?;
                Ok(Work::Part(held))
            }
        }
    }
}

pub(crate) enum Work<Tx: Send + 'static> {
    Step(Box<Begun<Tx>>),
    Part(Arc<Held<Tx>>),
}

pub(crate) enum Next<Tx: Send + 'static> {
    Part(Arc<Held<Tx>>),
    Done(Done),
}

impl<Tx: Send + 'static> Work<Tx> {
    /// Whether this is inside of a part of a step that has a limit for the bad items of all its parts.
    pub fn is_limited(&self) -> bool {
        let around = match self {
            Work::Part(held) => held.around(),
            Work::Step(begun) => begun.around.as_ref(),
        };
        around.is_some_and(|around| around.and_around().any(|held| held.most_rejects.is_some()))
    }

    pub fn shared(&self) -> &Shared<Tx> {
        match self {
            Work::Part(held) => &held.shared,
            Work::Step(begun) => &begun.shared,
        }
    }

    /// The times that are set for it.
    pub fn settings(&self) -> Settings {
        match self {
            Work::Part(held) => held.settings,
            Work::Step(begun) => begun.settings,
        }
    }

    /// The part to work on, or the result if there is nothing left to do.
    pub async fn next(&mut self) -> Result<Next<Tx>, Error> {
        let begun = match self {
            Work::Part(held) => return Ok(Next::Part(Arc::clone(held))),
            Work::Step(begun) => begun,
        };
        let next = begun.only_part().await;
        if !matches!(next, Ok(Next::Part(_))) {
            begun.ended(&next);
        }
        next
    }

    /// Takes note of how the work ended. `None` if another process has the part by now.
    pub async fn end(
        &mut self,
        held: &Held<Tx>,
        worked: Result<Done, Error>,
    ) -> Result<Option<Done>, Error> {
        let begun = match self {
            Work::Part(_) => return worked.map(Some),
            Work::Step(begun) => begun,
        };
        let ended = match worked {
            Ok(done) => begun.is_done(&done).map(|()| Some(done)),
            Err(e) if e.kind() == ErrorKind::Lost => begun.lost(&held.claim).map(|()| None),
            Err(e) => {
                held.give_back().await;
                Err(begun.ends_with(e).await)
            }
        };
        if !matches!(ended, Ok(None)) {
            begun.ended(&ended);
        }
        ended
    }

    /// What the step returned, now or in an earlier start. Always takes the way through the store,
    /// so that a value that does not survive it is noticed at once.
    fn kept<T: DeserializeOwned>(&self, done: Done) -> Result<T, Error> {
        serde_json::from_value(done.output).map_err(|e| {
            let name = match self {
                Work::Step(begun) => format!("step `{}`", begun.at.step),
                Work::Part(held) => held.name(),
            };
            let what = format!(
                "what {name} returned cannot be read back. If its type was changed, only a new run can use the new one"
            );
            Error::new(ErrorKind::Changed, what).because(e).placed()
        })
    }
}

async fn run<Tx, T, W>(mut step: Work<Tx>, work: W) -> Result<T, Error>
where
    Tx: Send + 'static,
    T: Serialize + DeserializeOwned,
    W: AsyncFn(bool) -> Result<T>,
{
    loop {
        let held = match step.next().await? {
            Next::Done(done) => return step.kept(done),
            Next::Part(held) => held,
        };
        let worked = held.watch(async {
            let _busy = held.shared.busy();
            held.has_no_items()?;
            held.has_no_steps().await?;
            if held.shared.stop.is_set() {
                return Err(stopped());
            }
            let mut again = held.claim.again;
            let call = async || {
                let returned = work(again).await;
                again = true;
                returned
            };
            let failed = || held.name() + " failed";
            let writes = (&*held.tally, Phase::Write);
            let value = held.shared.persist(writes, held.patience(), failed, call);
            let output = stored(&value.await?).map_err(|e| held.unusable(e))?;
            let seq = held.claim.seq + 1;
            held.save(&Save {
                seq,
                output: Some(output.clone()),
                done: true,
                ..Save::default()
            })
            .await?;
            Ok(Done {
                output,
                counts: held.claim.counts,
                ..Done::default()
            })
        });
        let worked = worked.await;
        if let Some(done) = step.end(&held, worked).await? {
            return step.kept(done);
        }
    }
}

async fn tx<Tx, T, W>(mut step: Work<Tx>, work: W) -> Result<T, Error>
where
    Tx: Send + 'static,
    T: Serialize + DeserializeOwned,
    W: AsyncFn(&mut Tx) -> Result<T>,
{
    loop {
        let held = match step.next().await? {
            Next::Done(done) => return step.kept(done),
            Next::Part(held) => held,
        };
        let worked = held.watch(async {
            let _busy = held.shared.busy();
            held.has_no_items()?;
            held.has_no_steps().await?;
            let mut patience = held.patience();
            let mut save = Save {
                seq: held.claim.seq + 1,
                done: true,
                ..Save::default()
            };
            loop {
                let room = held.room(false, &mut patience).await?;
                let tried = match held.begin().await {
                    Err(tried) => tried,
                    Ok(tx) if held.shared.stop.is_set() => {
                        held.undo(tx).await;
                        return Err(stopped());
                    }
                    Ok(mut tx) => {
                        let work = async |tx: &mut Tx| {
                            let _works = held.tally.measure(Phase::Write);
                            let returned = work(tx).await?;
                            save.output = Some(stored(&returned).map_err(|e| held.unusable(e))?);
                            Ok(None)
                        };
                        let worked = held.work_in(&mut tx, work).await;
                        held.conclude(tx, worked, &save).await
                    }
                };
                // Others can have it while this waits before the next try.
                drop(room);
                match tried {
                    Tried::Saved => break,
                    Tried::Lost => return Err(lost()),
                    Tried::Again(e) => {
                        let what = held.name() + " failed";
                        let wait = patience.wait(|| held.shared.stayed(what, e));
                        held.tally.pause(wait).await?;
                    }
                    Tried::Data(e) | Tried::Failed(e) => {
                        return Err(Error::from_work(|| held.name() + " failed", e));
                    }
                }
            }
            Ok(Done {
                output: save.output.unwrap_or_default(),
                counts: held.claim.counts,
                ..Done::default()
            })
        });
        let worked = worked.await;
        if let Some(done) = step.end(&held, worked).await? {
            return step.kept(done);
        }
    }
}

/// A step that is split into parts. Made by [`Step::parts`].
#[must_use = "a step does nothing until `each` is awaited"]
pub struct Parts<Tx: Send + 'static, I, F> {
    step: Step<Tx>,
    split: F,
    most_rejects: Option<u64>,
    input: PhantomData<fn() -> I>,
}

impl<Tx: Send + 'static, I, F> fmt::Debug for Parts<Tx, I, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Parts({}{})", self.step.within, self.step.name)
    }
}

impl<Tx, I, F> Parts<Tx, I, F>
where
    Tx: Send + 'static,
    I: Serialize + DeserializeOwned,
    F: AsyncFn() -> Result<Vec<I>>,
{
    /// How many bad items all parts together may set aside, over all starts, before the step fails. Each part can have a
    /// [limit of its own](Reading::max_rejects) as well. Without this one only that counts.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # struct Tx;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn insert(tx: &mut Tx, orders: &[Order]) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<Tx>) -> Result<()> {
    /// // At most 100 in all files together, and it does not matter in which of them.
    /// let files = cx.step("load").parts(async || Ok(vec!["a.csv".to_string(), "b.csv".into()]));
    /// files.max_rejects(100).each(2, async |part, file| {
    ///     part.read(csv::<Order>(file)).write(async |tx, orders| insert(tx, orders).await).await?;
    ///     Ok(())
    /// }).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// It counts what is read with [`Part::read`]. A [step inside of a part](Part::step) has a count of its own, so with this limit
    /// such a step cannot set anything aside, and is refused if it wants to.
    ///
    /// Parts that are worked on at the same moment only know of each other's items once these are saved. So each of them can pass it
    /// by the items that it sets aside in one chunk. For a share of the records of each part there is
    /// [`max_reject_share`](Reading::max_reject_share). If you need one of all parts, compare the [`Counts`] that the step returns.
    #[doc(alias = "skip_limit")]
    pub fn max_rejects(mut self, items: u64) -> Self {
        self.most_rejects = Some(items);
        self
    }

    /// Works on the parts, on `at_once` of them at the same time in this process.
    ///
    /// The function gets the part and its input. Either it does one piece of work, with
    /// [`Part::read`], [`Part::tx`] or [`Part::run`], or the part has steps of its own,
    /// made with [`Part::step`].
    ///
    /// A part that fails does not keep the others from being finished. After that the step fails
    /// and says why, and the next start works on the failed ones again. But if one of its functions says with [`fatal`](crate::fatal)
    /// that it is no use to go on, this start begins no other part.
    ///
    /// All parts of a process are one task, so their functions wait at the same time, but compute one after the other. For work
    /// that computes start the job in more processes, or see [`at_once`](Reading::at_once).
    ///
    /// What the function does after the work of its part is not done again, because the part is
    /// done by then. If it fails there, the step returns this error once, and the next start goes
    /// past the step. If the process dies there, nobody hears of it. What must not get lost is a
    /// step of its own, made with [`Part::step`].
    #[doc(alias("concurrency", "for_each_concurrent", "grid_size", "throttle_limit"))]
    pub async fn each<W>(self, at_once: usize, work: W) -> Result<Counts, Error>
    where
        W: AsyncFn(Part<Tx>, I) -> Result<()>,
    {
        let Parts {
            step,
            split,
            most_rejects,
            ..
        } = self;
        let Work::Step(mut begun) = step.begin()? else {
            unreachable!("a step begins as one")
        };
        (begun.split, begun.most_rejects) = (true, most_rejects);
        let counts = begun.all_parts(at_once, split, work).await;
        begun.ended(&counts);
        counts
    }
}

impl<Tx: Send + 'static> Begun<Tx> {
    /// Splits the step if nobody has done so, and works on its parts.
    async fn all_parts<I, F, W>(
        &mut self,
        at_once: usize,
        split: F,
        work: W,
    ) -> Result<Counts, Error>
    where
        I: Serialize + DeserializeOwned,
        F: AsyncFn() -> Result<Vec<I>>,
        W: AsyncFn(Part<Tx>, I) -> Result<()>,
    {
        let begun = self;
        if at_once == 0 {
            return Err(begun.error(ErrorKind::Misuse, ": `each(0, ..)` would do nothing"));
        }
        let first = match begun.find().await {
            Ok(Some(first)) => Ok(first),
            Ok(None) => {
                let inputs = async {
                    let what = || format!("cannot split step `{}`", begun.at.step);
                    let Settings {
                        patience, pauses, ..
                    } = begun.settings;
                    let patience = begun.shared.patience().lasting(patience);
                    let patience = patience.with_pauses(pauses);
                    let works = (&*begun.entered.tally, Phase::Work);
                    let inputs = begun.shared.persist(works, patience, what, split).await?;
                    let inputs = async { inputs.iter().map(stored).collect::<Result<_, _>>() };
                    let inputs = begun.shared.caught(inputs).await;
                    let inputs =
                        inputs.map_err(|panicked| Error::from_work(what, panicked.into()))?;
                    inputs.map_err(|e| {
                        let what = ": the input of a part cannot be kept as JSON";
                        begun.error(ErrorKind::Misuse, what).because(e)
                    })
                };
                begun.say_that_it_begins();
                let inputs = {
                    let _called = begun.entered.calls();
                    // The function can have steps in it, so there is room for its future only once.
                    let inputs = pin!(inputs);
                    begun.unless_left(begun.in_time(inputs)).await
                };
                match inputs {
                    Ok(inputs) => begun.split(&inputs).await,
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        };
        let first = match first {
            Ok(first) => first,
            Err(e) => return Err(begun.ends_with(e).await),
        };
        let workers = match &first {
            Taken::Part(held) => at_once.min(held.claim.parts as usize),
            _ => 1,
        };
        let (first, here) = (Mutex::new(Some(first)), Mutex::default());
        // Each ends by itself, so that none is cut off in the middle of a chunk.
        let ends = join_all((0..workers).map(|_| begun.some_parts(&first, &here, &work))).await;

        let (mut all, mut given_up, mut errors) = (None, vec![], vec![]);
        for end in ends {
            match end {
                Ok(Taken::Done(done)) => all = Some(done),
                Ok(Taken::Left(parts)) => given_up = parts,
                Ok(_) => {}
                Err(e) => errors.push(e),
            }
        }
        let Here { mut failed, .. } = here
            .into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        failed.sort_by_key(|failure| failure.part);
        if let Some(done) = all {
            begun.is_done(&done)?;
            // Others may have finished what failed here. But no later start will see an error that
            // came after the work of a part.
            let late = failed.into_iter().map(|failure| failure.error);
            return match begun.all_of(late.filter(Error::is_late).collect()) {
                Some(error) => {
                    begun.entered.allow_again();
                    Err(error.of_step(OfStep {
                        is_done: true,
                        ..begun.this(false)
                    }))
                }
                None => Ok(done.counts),
            };
        }
        let (mut stops, mut errors): (Vec<_>, Vec<_>) = errors
            .into_iter()
            .partition(|e| e.kind() == ErrorKind::Stopped);
        if !given_up.is_empty() {
            errors.push(begun.given_up(&given_up));
        }
        errors.extend(failed.into_iter().map(|failure| failure.error));
        let error = match (stops.pop(), begun.all_of(errors)) {
            (Some(stopped), None) => stopped,
            // The wish to stop does not hide what went wrong before.
            (Some(stopped), Some(error)) => stopped.because(error),
            (None, Some(error)) => error,
            (None, None) => begun.error(ErrorKind::Database, " has parts that nobody can take"),
        };
        Err(begun.ends_with(error).await)
    }
}

/// What the workers of one start know of each other.
#[derive(Default)]
struct Here {
    /// The parts they work on. If the database was away for a while, the lease of such a part can
    /// have run out, and another worker would get it.
    busy: BTreeSet<i32>,
    failed: Vec<Failure>,
    /// Whether one of them has said that it is no use to go on, so that no part is begun any more.
    is_over: bool,
}

struct Failure {
    part: i32,
    error: Error,
}

impl Here {
    /// The parts that are not for another worker of this start (R14).
    fn taken(&self) -> Vec<i32> {
        let failed = self.failed.iter().map(|failure| failure.part);
        failed.chain(self.busy.iter().copied()).collect()
    }

    /// The same for one that looks for a part, or nothing if it should not.
    fn wanted(&self) -> Option<Vec<i32>> {
        (!self.is_over).then(|| self.taken())
    }
}

impl<Tx: Send + 'static> Begun<Tx> {
    /// Works on one part after another until none is left for this start.
    async fn some_parts<I: DeserializeOwned>(
        &self,
        first: &Mutex<Option<Taken<Tx>>>,
        here: &Mutex<Here>,
        work: &impl AsyncFn(Part<Tx>, I) -> Result<()>,
    ) -> Result<Taken<Tx>, Error> {
        loop {
            let taken = lock(first).take();
            let taken = match taken {
                Some(taken) => taken,
                None => match self.unless_left(self.take(|| lock(here).wanted())).await {
                    Err(e) if e.kind() == ErrorKind::Stopped && lock(here).taken().is_empty() => {
                        return self.done_anyway().await.ok_or(e);
                    }
                    taken => taken?,
                },
            };
            let held = match taken {
                Taken::Part(held) => held,
                Taken::NotSplit => {
                    return Err(self.error(ErrorKind::Database, " has lost its parts"));
                }
                end => return Ok(end),
            };
            let part = held.claim.part;
            // Something may have happened to it here while this worker was asking.
            let is_free = !lock(here).taken().contains(&part);
            if !is_free {
                held.give_back().await;
                continue;
            }
            lock(here).busy.insert(part);
            let _at_work = AtWork(&held);
            let worked = held.watch(self.one_part(&held, work)).await;
            let worked = match worked {
                Err(e) if e.kind() == ErrorKind::Lost => self.lost(&held.claim),
                worked => worked,
            };
            // Before it is free, or another worker of this start would take it (R14).
            let mut stopped = None;
            {
                let mut here = lock(here);
                here.busy.remove(&part);
                match worked {
                    Ok(()) => continue,
                    Err(e) if e.kind() == ErrorKind::Stopped => stopped = Some(e),
                    Err(error) => {
                        let error = match held.may_be_done() {
                            true => error.late(),
                            false => error,
                        };
                        here.is_over |= error.is_the_end();
                        here.failed.push(Failure { part, error });
                    }
                }
            }
            held.give_back().await;
            if let Some(e) = stopped {
                return Err(e);
            }
        }
    }

    /// The end of the step, if there is nothing left of it. A start that was asked to stop takes no part any more,
    /// but the last one can have been done all the same (R29).
    async fn done_anyway(&self) -> Option<Taken<Tx>> {
        let (shared, lease) = (&self.shared, self.shared.settings.lease);
        // The steps that run beside this one have as long to come to the end of their chunks. The last part can have
        // taken longer than that, because nobody interrupts a function.
        let until = shared.work_until(shared.stop.since()?);
        let until = until.max(Instant::now() + lease / 10);
        let done = shared.call("find out whether a step is done", || {
            shared.store.done(&self.at)
        });
        let done = timeout_at(until, done).await.ok()?.ok()??;
        Some(Taken::Done(done))
    }

    async fn one_part<I: DeserializeOwned>(
        &self,
        held: &Arc<Held<Tx>>,
        work: &impl AsyncFn(Part<Tx>, I) -> Result<()>,
    ) -> Result<(), Error> {
        let steps = &self.shared.steps;
        let within = held.within();
        // The part may have been here before, and lost to another process in between.
        steps.free(&within);
        let input = serde_json::from_value(held.claim.input.clone()).map_err(|e| {
            let what = match held.claim.input.is_null() && held.claim.parts == 1 {
                true => self.error(
                    ErrorKind::Changed,
                    " was not split when it began, and now it is",
                ),
                false => {
                    let name = held.name();
                    let what = format!(
                        "{name}: its input cannot be read. The type was changed after the split"
                    );
                    Error::new(ErrorKind::Changed, what).placed()
                }
            };
            what.because(e)
        })?;
        let part = Part {
            held: Arc::clone(held),
            within: within.clone(),
        };
        let worked = self.shared.guard(async { work(part, input).await }).await;
        held.close();
        if let Err(e) = worked {
            if !held.is_done() {
                return Err(Error::from_work(|| format!("{} failed", held.name()), e));
            }
            let what = || {
                format!(
                    "{} is done, but its function failed after that",
                    held.name()
                )
            };
            let error = Error::from_work(what, e);
            // Also if it ended early because of the wish to stop: nobody will do the rest.
            return Err(match error.kind() {
                ErrorKind::Stopped => error.of_kind(ErrorKind::Function).late(),
                _ => error.late(),
            });
        }

        match held.used() {
            Use::Work if held.is_done() => Ok(()),
            Use::Steps => {
                held.save(&Save {
                    seq: held.claim.seq + 1,
                    counts: steps.counts(&within),
                    done: true,
                    inside: Some(Inside {
                        begun: steps.begun(&within),
                        within,
                    }),
                    ..Save::default()
                })
                .await
            }
            Use::Work => {
                let what = format!(
                    "the function for {} came back without an error, but its work is not done",
                    held.name()
                );
                Err(Error::new(ErrorKind::Unfinished, what).placed())
            }
            Use::Nothing => {
                let what = format!(
                    "the function for {} came back without having done anything",
                    held.name()
                );
                Err(Error::new(ErrorKind::Misuse, what).placed())
            }
        }
    }

    /// One error that says what all of these say. It has the kind of the first one.
    ///
    /// No later start meets the ones again that came after the work of a part. So it has each of
    /// them, and before the others.
    fn all_of(&self, mut errors: Vec<Error>) -> Option<Error> {
        // All workers may have met the same one, such as a database that is away.
        errors.dedup_by_key(|e| self.shared.text(e));
        if errors.len() < 2 {
            return errors.pop();
        }
        let (late, others): (Vec<_>, Vec<_>) = errors.iter().partition(|e| e.is_late());
        let said = late.iter().chain(others.iter().take(10));
        let mut what: Vec<_> = said.map(|e| self.shared.text(*e)).collect();
        if others.len() > 10 {
            what.push(format!("and {} more", others.len() - 10));
        }
        let what = format!(" failed: {}", what.join("; "));
        let error = self.error(errors[0].kind(), what).of(&errors);
        Some(if late.is_empty() { error } else { error.late() })
    }
}

/// One part of a step. Made by [`Parts::each`].
#[doc(alias("partition", "shard"))]
pub struct Part<Tx: Send + 'static> {
    held: Arc<Held<Tx>>,
    within: String,
}

impl<Tx: Send + 'static> fmt::Debug for Part<Tx> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Part({})", self.held.name())
    }
}

impl<Tx: Send + 'static> Part<Tx> {
    /// Which one it is, counting from 0.
    pub fn number(&self) -> usize {
        self.held.claim.part as usize
    }

    /// A step inside of this part. Its name has to be unique only here.
    ///
    /// A step outside of the part begins even if the database has lost this one in a failover, because
    /// it is only asked for those beside it (R12). So what the job needs of this step outside of the part, it
    /// reads from the database.
    pub fn step(&self, name: impl Into<String>) -> Step<Tx> {
        let around = Some(Arc::clone(&self.held));
        Step {
            shared: Arc::clone(&self.held.shared),
            settings: self.held.settings,
            within: self.within.clone(),
            around,
            name: name.into(),
            formerly: vec![],
            before: vec![],
        }
    }

    /// Reads items, to be written or sent in chunks. The part is done when they are.
    pub fn read<S: Source>(&self, source: S) -> Reading<Tx, S, Keep> {
        Reading::new(Target::Part(Arc::clone(&self.held)), source)
    }

    /// The whole part in one transaction. See [`Step::tx`].
    pub async fn tx<T, W>(&self, work: W) -> Result<T, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFn(&mut Tx) -> Result<T>,
    {
        tx(Target::Part(Arc::clone(&self.held)).begin()?, work).await
    }

    /// The whole part as something that is done at least once. See [`Step::run`].
    pub async fn run<T, W>(&self, work: W) -> Result<T, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFn(bool) -> Result<T>,
    {
        run(Target::Part(Arc::clone(&self.held)).begin()?, work).await
    }
}
