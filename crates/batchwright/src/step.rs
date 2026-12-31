//! Steps, and the parts a step can be split into.

use crate::chunk::{Keep, Reading};
use crate::error::{Error, ErrorKind, Result};
use crate::held::{AtWork, Held, Tried, Use, lost};
use crate::json::stored;
use crate::shared::{Clock, Shared, list, lock, names, pause, stopped};
use crate::source::Source;
use crate::steps::Entered;
use crate::store::{Claim, Counts, Done, Inside, Save, StepId, Take, Unfinished, VANISHED_LIMIT};
use futures_util::future::join_all;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// Between the name of a part and that of a step inside of it: `files[3] > load`.
pub(crate) const INSIDE: &str = " > ";

/// How long a new step waits for the program to come to one that was left open (R8).
const PATIENCE_FOR_OTHERS: Duration = Duration::from_secs(10);

/// What a job gets to work with. `Tx` is the transaction of the database.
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
    pub fn step(&self, name: impl Into<String>) -> Step<Tx> {
        Step {
            shared: Arc::clone(&self.0),
            within: String::new(),
            around: None,
            name: name.into(),
            before: vec![],
        }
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
    /// What the full name begins with, for a step inside of a part.
    within: String,
    around: Option<Arc<Held<Tx>>>,
    name: String,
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

    /// Does something and keeps what it returned. **At least once**: a process can die after
    /// the work and before the note about it.
    ///
    /// The function is told whether the work may have been done already, by an earlier process or
    /// by a try before this one. For work in the database there is [`tx`](Self::tx), which does it
    /// exactly once.
    ///
    /// A run is not completed while one of its steps is not done, even if the job goes on after the
    /// error. If a step may fail, its function returns the error as a value: `Ok(Err(text))`.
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
    /// nothing more in a transaction, and MongoDB ends it, so nothing could be saved in it if the function goes on.
    pub async fn tx<T, W>(self, work: W) -> Result<T, Error>
    where
        T: Serialize + DeserializeOwned,
        W: AsyncFn(&mut Tx) -> Result<T>,
    {
        tx(self.begin()?, work).await
    }

    /// Reads items, to be written or sent in chunks.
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
    pub fn parts<I, F>(self, split: F) -> Parts<Tx, I, F>
    where
        F: AsyncFn() -> Result<Vec<I>>,
    {
        Parts {
            step: self,
            split,
            input: PhantomData,
        }
    }

    fn begin(self) -> Result<Work<Tx>, Error> {
        let Step {
            shared,
            within,
            around,
            name,
            before,
        } = self;
        if name.is_empty()
            || name.len() > 200
            || name.contains(char::is_control)
            || name.contains(INSIDE)
        {
            let what = "the name of a step has 1 to 200 bytes, no control characters and no ` > `";
            return Err(shared.misuse(format!("{what}: {name:?}")));
        }
        if let Some(around) = &around {
            around.use_for(Use::Steps)?;
        }
        let at = StepId {
            run: shared.run,
            step: format!("{within}{name}").into(),
        };
        let Some(entered) = shared.steps.enter(&within, &at.step) else {
            return Err(shared.misuse(format!("two steps are called `{}`", at.step)));
        };
        Ok(Work::Step(Begun {
            shared,
            at,
            within,
            around,
            before,
            entered,
            split: false,
            losses: Mutex::default(),
        }))
    }
}

/// A step the program is in.
pub(crate) struct Begun<Tx: Send + 'static> {
    shared: Arc<Shared<Tx>>,
    at: StepId,
    within: String,
    around: Option<Arc<Held<Tx>>>,
    before: Vec<String>,
    entered: Entered,
    /// Whether it is one that the job splits.
    split: bool,
    /// How often in a row each part was lost, and how much was saved for it at that time.
    losses: Mutex<BTreeMap<i32, (i32, i64)>>,
}

enum Taken<Tx: Send + 'static> {
    NotSplit,
    Part(Arc<Held<Tx>>),
    Done(Done),
    Left(Vec<i32>),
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

    /// Takes a part, or waits until there is one or none is left.
    async fn take(&self, except: impl Fn() -> Vec<i32>) -> Result<Taken<Tx>, Error> {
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
            let seen = self.shared.steps.seen_done(&self.within);
            match self.shared.take(&self.at, except(), seen).await? {
                Take::NotSplit => return Ok(Taken::NotSplit),
                Take::Part(claim) => {
                    let held = Held::new(&self.shared, self.around.clone(), !self.split, claim);
                    // Both can have changed while the database answered.
                    if !stop.is_set() && !self.is_left() {
                        return Ok(Taken::Part(Arc::new(held)));
                    }
                    held.give_back().await;
                    continue;
                }
                Take::Done(done) => return Ok(Taken::Done(done)),
                Take::Left(given_up) => return Ok(Taken::Left(given_up)),
                Take::Closed => {
                    let what = ": the run is not open any more. It was given up, another process completed it, or the \
                                database has lost it";
                    return Err(self.error(ErrorKind::Abandoned, what));
                }
                Take::Undone(steps) => return Err(self.comes_after(&steps)),
                Take::Wait => {}
            }
            pause(time, Some(stop)).await;
            time = (time * 2).min(longest);
        }
    }

    /// Takes the first part. If the step is new to the run, splits it before that.
    async fn first(
        &self,
        split: impl Future<Output = Result<Vec<Value>, Error>>,
    ) -> Result<Taken<Tx>, Error> {
        let shared = &self.shared;
        // Since when another step has been left like that, and which one once this has been for too long.
        let mut left: Option<Instant> = None;
        let mut too_long: Option<String> = None;
        loop {
            // Asked every time, because a process that is ahead of this one may do the step
            // meanwhile. Then it is not new, and what is open now is the step after it.
            let taken = self.take(Vec::new).await?;
            if !matches!(taken, Taken::NotSplit) {
                return Ok(taken);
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
            // Somebody who works on it is about to finish it.
            let owned = open.iter().any(|other| other.owned);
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
            if !pause(Duration::from_millis(200), Some(&shared.stop)).await {
                return Err(stopped());
            }
        }

        if shared.stop.is_set() {
            return Err(stopped());
        }
        let limit = shared.settings.time_limit;
        let clock = Clock::new(limit);
        let inputs = tokio::select! {
            biased;
            // First, because the job can have put the function aside and come back to it later.
            () = clock.over() => {
                let what = format!(": the function that splits it did not return for {limit:?}, which is the `time_limit`");
                return Err(self.error(ErrorKind::TimeLimit, what));
            }
            inputs = split => inputs?,
        };
        let around = self.around.as_ref().map(|around| &around.claim);
        let seen = shared.steps.seen_done(&self.within);
        // It can have taken long to find the parts, so this has all the time there is.
        let undone = shared
            .insist(shared.patience(), "split a step", || {
                let store = &shared.store;
                store.split(&self.at, shared.start, &inputs, around, &seen)
            })
            .await?;
        if !undone.is_empty() {
            return Err(self.comes_after(&undone));
        }
        let taken = self.take(Vec::new).await?;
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
             say so with `.before(\"{other}\")`. If `{other}` is not needed any more, only a new run can do without it"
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
                    allow it to be tried again with `unblock`";
        self.error(ErrorKind::GivenUp, format!("{which}: {what}"))
    }
}

impl<Tx: Send + 'static> Shared<Tx> {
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
    Step(Begun<Tx>),
    Part(Arc<Held<Tx>>),
}

pub(crate) enum Next<Tx: Send + 'static> {
    Part(Arc<Held<Tx>>),
    Done(Done),
}

impl<Tx: Send + 'static> Work<Tx> {
    /// The part to work on, or the result if there is nothing left to do.
    pub async fn next(&mut self) -> Result<Next<Tx>, Error> {
        let begun = match self {
            Work::Part(held) => return Ok(Next::Part(Arc::clone(held))),
            Work::Step(begun) => begun,
        };
        let first = begun.first(async { Ok(vec![Value::Null]) });
        match begun.unless_left(first).await {
            Ok(Taken::Part(held)) if held.claim.parts != 1 || !held.claim.input.is_null() => {
                held.give_back().await;
                let what = format!(
                    " was split into {} parts when it began, and now it is not",
                    held.claim.parts
                );
                Err(begun.error(ErrorKind::Changed, what))
            }
            Ok(Taken::Part(held)) => Ok(Next::Part(held)),
            Ok(Taken::Done(done)) => {
                begun.entered.done(done.counts);
                Ok(Next::Done(done))
            }
            Ok(Taken::Left(given_up)) => Err(begun.given_up(&given_up)),
            Ok(Taken::NotSplit) => Err(begun.error(ErrorKind::Database, " has lost its part")),
            Err(e) => Err(begun.shared.obey(&begun.at, e).await),
        }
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
        match worked {
            Ok(done) => {
                begun.entered.done(done.counts);
                Ok(Some(done))
            }
            Err(e) if e.kind() == ErrorKind::Lost => {
                begun.lost(&held.claim)?;
                Ok(None)
            }
            Err(e) => {
                held.give_back().await;
                Err(begun.shared.obey(&begun.at, e).await)
            }
        }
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
            let value = held.shared.persist(|| held.name() + " failed", call);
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
            let mut patience = held.shared.patience();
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
                            let returned = work(tx).await?;
                            save.output = Some(stored(&returned).map_err(|e| held.unusable(e))?);
                            Ok(())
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
                        patience.wait(|| held.shared.stayed(what, e)).await?;
                    }
                    Tried::Data(e) | Tried::Failed(e) => {
                        return Err(Error::from_work(|| held.name() + " failed", e));
                    }
                }
            }
            Ok(Done {
                output: save.output.unwrap_or_default(),
                counts: held.claim.counts,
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
    /// Works on the parts, on `at_once` of them at the same time in this process.
    ///
    /// The function gets the part and its input. Either it does one piece of work, with
    /// [`Part::read`], [`Part::tx`] or [`Part::run`], or the part has steps of its own,
    /// made with [`Part::step`].
    ///
    /// A part that fails does not keep the others from being finished. After that the step fails
    /// and says why, and the next start works on the failed ones again.
    ///
    /// All parts of a process are one task, so their functions wait at the same time, but compute one after the other. For work
    /// that computes start the job in more processes, or see [`at_once`](Reading::at_once).
    ///
    /// What the function does after the work of its part is not done again, because the part is
    /// done by then. If it fails there, the step returns this error once, and the next start goes
    /// past the step. If the process dies there, nobody hears of it. What must not get lost is a
    /// step of its own, made with [`Part::step`].
    pub async fn each<W>(self, at_once: usize, work: W) -> Result<Counts, Error>
    where
        W: AsyncFn(Part<Tx>, I) -> Result<()>,
    {
        let Parts { step, split, .. } = self;
        let Work::Step(mut begun) = step.begin()? else {
            unreachable!("a step begins as one")
        };
        if at_once == 0 {
            return Err(begun.error(ErrorKind::Misuse, ": `each(0, ..)` would do nothing"));
        }
        begun.split = true;
        let split = async {
            let what = || format!("cannot split step `{}`", begun.at.step);
            let inputs = begun.shared.persist(what, split).await?;
            let inputs = inputs.iter().map(stored).collect::<Result<_, _>>();
            inputs.map_err(|e| {
                let what = ": the input of a part cannot be kept as JSON";
                begun.error(ErrorKind::Misuse, what).because(e)
            })
        };
        let first = match begun.unless_left(begun.first(split)).await {
            Ok(first) => first,
            Err(e) => return Err(begun.shared.obey(&begun.at, e).await),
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
            begun.entered.done(done.counts);
            // Others may have finished what failed here. But no later start will see an error that
            // came after the work of a part.
            let late = failed.into_iter().map(|failure| failure.error);
            return match begun.all_of(late.filter(Error::is_late).collect()) {
                Some(error) => {
                    begun.entered.allow_again();
                    Err(error)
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
        Err(begun.shared.obey(&begun.at, error).await)
    }
}

/// What the workers of one start know of each other.
#[derive(Default)]
struct Here {
    /// The parts they work on. If the database was away for a while, the lease of such a part can
    /// have run out, and another worker would get it.
    busy: BTreeSet<i32>,
    failed: Vec<Failure>,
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
                None => match self.unless_left(self.take(|| lock(here).taken())).await {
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
        let until = shared.stop.since()? + lease / 2;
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
        let worked = work(part, input).await;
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
        let kind = errors[0].kind();
        let (late, others): (Vec<_>, Vec<_>) = errors.into_iter().partition(Error::is_late);
        let said = late.iter().chain(others.iter().take(10));
        let mut what: Vec<_> = said.map(|e| self.shared.text(e)).collect();
        if others.len() > 10 {
            what.push(format!("and {} more", others.len() - 10));
        }
        let error = self.error(kind, format!(" failed: {}", what.join("; ")));
        Some(if late.is_empty() { error } else { error.late() })
    }
}

/// One part of a step. Made by [`Parts::each`].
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
            within: self.within.clone(),
            around,
            name: name.into(),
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
