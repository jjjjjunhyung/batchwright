//! A part that belongs to this start.

use crate::error::{BoxError, Error, ErrorKind, Result};
use crate::log::{Instrument, Level, Span, debug, display, enabled, error_span, info, warn};
use crate::progress::{EVERY, Numbers, Phase, QUIET, Tally};
use crate::shared::{
    Active, Activity, Counted, Gone, LONG_FOR_A_CONNECTION, NoAnswer, Ownership, Patience, Pause,
    SETTLE, Settings, Shared, Which, lock, names, refused, stopped, unavailable,
};
use crate::step::INSIDE;
use crate::store::{Cause, Claim, CommitError, Fut, Save, Settled};
use futures_util::FutureExt;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::task::coop::unconstrained;
use tokio::time::{Instant, sleep, timeout};

/// What [`Store::check`](crate::store::Store::check) is for, in an error.
const CHECK: &str = "check a transaction";
const BACK: &str = "go back to a savepoint";

pub(crate) struct Held<Tx: Send + 'static> {
    pub shared: Arc<Shared<Tx>>,
    /// Those of the job, or what is set for the step.
    pub settings: Settings,
    /// How many items all parts of the step together may set aside, if that is limited.
    pub most_rejects: Option<u64>,
    pub claim: Claim,
    /// What this start has done for the part since it was taken.
    pub tally: Arc<Tally>,
    /// Whether the step has only this part.
    whole: bool,
    /// The part this one is inside of.
    around: Option<Arc<Held<Tx>>>,
    ownership: Arc<Ownership>,
    use_: Mutex<Use>,
    /// Whether the work on it is watched. Of a part that was given to a function, the one piece of work that the function does is watched as
    /// well, inside of that.
    is_watched: AtomicBool,
    /// Whether the function that was given the part has returned.
    closed: AtomicBool,
    /// For as long as this function goes on after the work of the part.
    rest: Mutex<Option<Counted>>,
    /// How many commits and questions about a transaction are on their way, for this part or one inside of it.
    saving: watch::Sender<usize>,
    done: AtomicBool,
    /// Whether a commit that ends the work is on its way, or nobody could find out what became of it.
    unknown: AtomicBool,
    given_back: AtomicBool,
    /// How many items of the next chunk are ready, and how many it can have.
    ready: [AtomicUsize; 2],
    /// The last error that passes, if nothing was saved since then.
    trouble: Mutex<Option<Error>>,
}

/// What a part is used for. It is one piece of work, or has steps of its own.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Use {
    Nothing,
    Work,
    Steps,
}

/// What a try to save came to.
pub(crate) enum Tried {
    Saved,
    /// Another process works on the part now, or it was given back.
    Lost,
    /// Nothing was saved, and the same can work the next time.
    Again(BoxError),
    /// Nothing was saved, because the database refuses the data.
    Data(BoxError),
    /// Nothing was saved, and trying again is no use.
    Failed(BoxError),
}

impl<Tx: Send + 'static> Held<Tx> {
    pub fn new(
        shared: &Arc<Shared<Tx>>,
        settings: Settings,
        most_rejects: Option<u64>,
        around: Option<Arc<Held<Tx>>>,
        whole: bool,
        claim: Claim,
        tally: Arc<Tally>,
    ) -> Self {
        let outer = std::iter::successors(around.as_deref(), |held| held.around.as_deref());
        let outer = outer.map(|held| Arc::clone(&held.ownership)).collect();
        let (step, part) = (&claim.at.step, claim.part);
        let name = match whole {
            true => format!("step `{step}`"),
            false => format!("step `{step}`, part {part}"),
        };
        let ownership = Ownership::new(&claim, name, settings.stall_limit, outer);
        let ownership = Arc::new(ownership);
        if settings.stall_limit / QUIET < EVERY {
            shared.is_short.notify_one();
        }
        lock(&shared.owned).insert(claim.owner, Arc::clone(&ownership));
        // It was not done after all.
        let which = (Arc::clone(&claim.at.step), claim.part);
        lock(&shared.failures).remove(&which);
        lock(&shared.cut_off).remove(&which);
        Held {
            shared: Arc::clone(shared),
            settings,
            most_rejects,
            claim,
            tally,
            whole,
            around,
            ownership,
            use_: Mutex::new(Use::Nothing),
            is_watched: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            rest: Mutex::default(),
            saving: watch::Sender::new(0),
            done: AtomicBool::new(false),
            unknown: AtomicBool::new(false),
            given_back: AtomicBool::new(false),
            ready: <_>::default(),
            trouble: Mutex::default(),
        }
    }

    /// How long a passing error of a function is tried again in this step.
    pub fn patience(&self) -> Patience<'_> {
        let patience = self.shared.patience().lasting(self.settings.patience);
        patience.with_pauses(self.settings.pauses)
    }

    /// For the errors about this part.
    pub fn name(&self) -> String {
        self.ownership.name.clone()
    }

    fn which(&self) -> Which {
        (Arc::clone(&self.claim.at.step), self.claim.part)
    }

    /// What the names of the steps inside of this part begin with.
    pub fn within(&self) -> String {
        format!("{}[{}]{INSIDE}", self.claim.at.step, self.claim.part)
    }

    /// The part around this one.
    pub fn around(&self) -> Option<&Arc<Held<Tx>>> {
        self.around.as_ref()
    }

    /// This part and the ones around it.
    pub fn and_around(&self) -> impl Iterator<Item = &Self> {
        std::iter::successors(Some(self), |held| held.around.as_deref())
    }

    /// Something got further that is no save: a piece of a large file is copied (R34). It counts like one, or every start would be cut off
    /// in the middle of that (R15).
    pub fn got_further(&self) {
        for held in self.and_around() {
            let clock = &held.ownership.still;
            clock.reset(clock.now());
        }
    }

    pub fn is_done(&self) -> bool {
        self.done.load(Relaxed)
    }

    /// The same, and also if nobody knows.
    pub fn may_be_done(&self) -> bool {
        self.is_done() || self.unknown.load(Relaxed)
    }

    pub fn used(&self) -> Use {
        *lock(&self.use_)
    }

    /// Its function has returned. From now on the part cannot be used for anything else.
    pub fn close(&self) {
        self.closed.store(true, Relaxed);
        lock(&self.rest).take();
    }

    /// Says what the part is used for (R30).
    pub fn use_for(&self, new: Use) -> Result<(), Error> {
        if self.closed.load(Relaxed) {
            let what = "is used after the function that was given the part has returned";
            return Err(self.shared.misuse(format!("{} {what}", self.name())));
        }
        if new == Use::Steps {
            self.has_no_items()?;
        }
        let mut now = lock(&self.use_);
        if *now == Use::Nothing || (*now, new) == (Use::Steps, Use::Steps) {
            *now = new;
            return Ok(());
        }
        let what = format!(
            "{} is worked on twice: give it steps of its own with `part.step`",
            self.name()
        );
        Err(self.shared.misuse(what))
    }

    /// For something its function returned that cannot be stored.
    pub fn unusable(&self, error: serde_json::Error) -> Error {
        let what = format!("{}: what it returned cannot be kept as JSON", self.name());
        Error::new(ErrorKind::Misuse, what).because(error).placed()
    }

    /// Refuses to do something else where an earlier start has written or sent items (R28).
    pub fn has_no_items(&self) -> Result<(), Error> {
        if self.claim.seq == 0 {
            return Ok(());
        }
        let what = format!(
            "{}: an earlier start wrote or sent some of its items, and now it is no step for items any more",
            self.name()
        );
        Err(Error::new(ErrorKind::Changed, what).placed())
    }

    /// Refuses to do the work of the part itself where it has begun with steps inside of it. What they
    /// have done would be done once more, and nobody would do the rest (R4, R28).
    pub async fn has_no_steps(&self) -> Result<(), Error> {
        if self.claim.seq > 0 {
            // Whoever saved the first items has asked this. A step that is there now was stored after that,
            // and nobody will work on it (R4).
            return Ok(());
        }
        let (shared, within) = (&self.shared, self.within());
        let mut begun = shared.steps.begun(&within);
        // One that an earlier owner has begun is there since before the part was taken from it.
        if begun.is_empty() && self.claim.again {
            let look = || shared.store.begun(shared.run, &within);
            begun = shared.call("look for steps inside of it", look).await?;
        }
        if begun.is_empty() {
            return Ok(());
        }
        let what = format!(
            "{}: it was begun with steps inside of it ({}), and now it is worked on without them",
            self.name(),
            names(&begun)
        );
        Err(Error::new(ErrorKind::Changed, what).placed())
    }

    /// Does the work, unless the part gets lost or nothing is saved for too long.
    pub fn watch<T>(
        &self,
        work: impl Future<Output = Result<T, Error>>,
    ) -> impl Future<Output = Result<T, Error>> {
        // Steps can be inside of steps, and jobs inside of those. What is in there is not a part of this future, because the compiler only
        // follows so many types inside of each other, and the stack ends somewhere, too.
        self.watch_boxed(Box::pin(work))
    }

    async fn watch_boxed<T>(
        &self,
        mut work: Pin<Box<impl Future<Output = Result<T, Error>>>>,
    ) -> Result<T, Error> {
        let is_inside = self.is_watched.swap(true, Relaxed);
        let mut worked = pin!(async {
            let work = async {
                {
                    let _waits = self.tally.measure(Phase::Wait);
                    self.alone().await;
                }
                self.may_be_called()?;
                // For code of the job that is none of its functions, such as what makes JSON of a result. The functions are called through
                // `guard`.
                let worked = self.shared.caught(work.as_mut()).await;
                worked.unwrap_or_else(|panicked| {
                    let what = || format!("{} failed", self.name());
                    Err(Error::from_work(what, panicked.into()))
                })
            };
            tokio::select! {
                biased;
                // First, because the job can have put the work aside and come back to it when the part is gone.
                () = self.taken_away() => Err(lost()),
                // The same for its time. Another function can have its room by now.
                () = self.ownership.still.over() => Err(self.too_slow()),
                worked = work => worked,
            }
        });
        let worked = poll_fn(|cx| {
            // On several threads the part can be given back at any moment. The next owner looks for this after that, so
            // this has to be there before the look whether it was.
            let _active = self.active(None);
            worked.as_mut().poll(cx)
        });
        let (step, part) = (&*self.claim.at.step, self.claim.part);
        // The function of a part and the work that it does there are about the same part. In a task of its own that has no span yet.
        let span = match is_inside && !Span::current().is_none() {
            true => Span::none(),
            false => error_span!("part", step, part),
        };
        let worked = worked.instrument(span).await;
        let worked = worked.map_err(|e| match e.kind() {
            // It is about something else, such as another job that the function has run. If this counted as the end of the work here,
            // the part would be taken again and again.
            ErrorKind::Lost if !self.is_left() => e.of_kind(ErrorKind::Function),
            _ => e,
        });
        match worked {
            Err(e) if [ErrorKind::Lost, ErrorKind::Stopped].contains(&e.kind()) => Err(e),
            Err(e) => {
                let steps = self.and_around().map(|held| &held.claim.at.step);
                self.shared.panicked_in(&e, steps.map(Arc::clone));
                // Those that stop wait for this one, or its error could get lost (R29).
                let _busy = self.shared.busy();
                // If another process has the part, that is why this one failed. What it wrote was
                // there already. A late error is about something that no other process does.
                if !e.is_late() && self.is_lost(e.kind()).await {
                    return Err(lost());
                }
                let failure = self.shared.text(&e);
                if !is_inside {
                    let error = self.shared.stored(&failure);
                    let (step, part) = (&*self.claim.at.step, self.claim.part);
                    warn!(step, part, error, "a part has failed");
                }
                lock(&self.shared.failures).insert(self.which(), failure);
                Err(e)
            }
            worked => worked,
        }
    }

    /// Ends when another process has the part, but not in the middle of a save. The heartbeat can meet
    /// the last save of this part on its way, and then the part may be gone because it is done. And one for a
    /// part inside of it can count all the same, so the function there has to hear of it (R14). Nor in the middle of a
    /// question about a transaction: this start can get the part back, and has to know by then what its function has done
    /// (R20).
    async fn taken_away(&self) {
        self.left().await;
        if self.may_be_done() {
            std::future::pending().await
        }
    }

    /// Whether this start has nothing to do with the part any more: another process has it, or it was given back.
    pub fn is_left(&self) -> bool {
        self.ownership.lost.is_set()
    }

    /// Ends when this is so, and nothing is being saved any more for the part or inside of it.
    pub async fn left(&self) {
        // Tokio lets others go first after so many waits. If that was between these two, the work would go on once more.
        unconstrained(async {
            self.ownership.lost.wait().await;
            let _ = self.saving.subscribe().wait_for(|n| *n == 0).await;
        })
        .await;
    }

    /// Whether another process has the part by now, for an error of this kind. If that cannot be
    /// found out, no.
    async fn is_lost(&self, kind: ErrorKind) -> bool {
        if self.may_be_done() || self.ownership.lost.is_set() {
            return !self.may_be_done();
        }
        let patience = match kind {
            // It has been away for long already.
            ErrorKind::Unavailable | ErrorKind::Database => self
                .shared
                .patience()
                .counted_from(self.shared.away())
                .at_most(self.shared.settings.lease),
            _ => self.shared.patience(),
        };
        matches!(self.ask(patience).await, Err(e) if e.kind() == ErrorKind::Lost)
    }

    fn too_slow(&self) -> Error {
        let limit = self.settings.stall_limit;
        let mut what = format!(
            "{}: nothing was saved for {limit:?}, which is the `stall_limit`",
            self.name()
        );
        let [ready, of] = [0, 1].map(|n| self.ready[n].load(Relaxed));
        if of > 0 {
            what += &format!(
                ". {ready} of {of} items of its chunk were ready. Smaller ones (`chunks`), or ones that also end after some time \
                 (`or_after`), are saved sooner"
            );
        }
        let error = Error::new(ErrorKind::Stalled, what).placed();
        match lock(&self.trouble).take() {
            Some(trouble) => error.because(trouble),
            None => error,
        }
    }

    /// Takes note of how far the next chunk has come, for the case that it is never saved.
    pub fn is_ready(&self, items: usize, of: usize) {
        self.ready[0].store(items, Relaxed);
        self.ready[1].store(of, Relaxed);
    }

    /// Waits before something is tried again.
    pub async fn rest(&self, pause: Pause<'_>) -> Result<(), Error> {
        let _waits = self.tally.measure(Phase::Wait);
        pause.wait(&self.trouble).await
    }

    /// Asks the database whether the part is still ours, and renews the lease. This process may
    /// have been frozen, and no clock of its own tells it so for certain.
    pub async fn confirm(&self) -> Result<(), Error> {
        self.ask(self.shared.patience()).await
    }

    /// The same, but asks only if the lease was not renewed for half its length.
    pub async fn secure(&self) -> Result<(), Error> {
        let renewed = *lock(&self.ownership.renewed);
        match renewed.is_some_and(|at| at.elapsed() < self.shared.settings.lease / 2) {
            true => Ok(()),
            false => self.confirm().await,
        }
    }

    async fn ask(&self, patience: Patience<'_>) -> Result<(), Error> {
        let renew = || -> Fut<'_, _> { Box::pin(self.shared.renew(Some(self.claim.owner))) };
        self.shared.insist(patience, "renew a lease", renew).await?;
        if self.ownership.lost.is_set() {
            Err(lost())
        } else {
            Ok(())
        }
    }

    /// Waits until the database has room for one more transaction in which a function of the job works. The others can take
    /// hours, so this has no time limit, and does not count for the one of the part, nor for how long something is tried
    /// again (R15).
    ///
    /// `is_urgent` is for what the job writes about items that were sent. That does not end with the wish to stop.
    pub async fn room(
        &self,
        is_urgent: bool,
        patience: &mut Patience<'_>,
    ) -> Result<InRoom<'_>, Error> {
        let (own, store) = (&self.ownership, &self.shared.store);
        if let Some(room) = store.room(is_urgent).now_or_never() {
            return own.has_room(room).then_some(InRoom(own)).ok_or_else(lost);
        }
        let (step, part) = (&*self.claim.at.step, self.claim.part);
        debug!(
            step,
            part, "waits for a connection, because other functions work with all of them"
        );
        let _waits = self.tally.measure(Phase::Wait);
        let since = Instant::now();
        let there = own.wait_for_room(Arc::clone(store), is_urgent);
        let there = there.ok_or_else(lost)?;
        let in_room = InRoom(own);
        tokio::select! {
            biased;
            () = there.notified() => {}
            // Nothing is lost if the function does not begin any more.
            () = self.shared.stop.wait(), if !is_urgent => return Err(stopped()),
            () = self.says_that_it_waits() => {}
        }
        let waited = since.elapsed();
        if let Some(Some(all)) = lock(&self.shared.waited).get_mut(self.at_the_top()) {
            *all += waited;
        }
        patience.leave_out(waited);
        Ok(in_room)
    }

    /// The name of the step at the top that this part is in.
    fn at_the_top(&self) -> &Arc<str> {
        let outermost = self.and_around().last().unwrap_or(self);
        &outermost.claim.at.step
    }

    /// Tells whoever watches the job why it takes long, for each step at the top once: as soon as its parts have waited for some seconds, all of
    /// them together (R32). Before that each of them waits for a moment whenever more of them work at the same time than there are
    /// connections. Never comes back.
    async fn says_that_it_waits(&self) {
        let (waited, top) = (&self.shared.waited, self.at_the_top());
        let before = *lock(waited)
            .entry(Arc::clone(top))
            .or_insert(Some(Duration::ZERO));
        if let Some(before) = before {
            sleep(LONG_FOR_A_CONNECTION.saturating_sub(before)).await;
            // Another part can have said it meanwhile.
            let is_first = lock(waited).insert(Arc::clone(top), None).flatten();
            if is_first.is_some() {
                info!(
                    step = &*self.claim.at.step,
                    part = self.claim.part,
                    "waits for a connection, because other functions work with all of them. `max_transactions` of the store lets more of them \
                     do that, in MongoDB `maxPoolSize` in the address"
                );
            }
        }
        std::future::pending().await
    }

    pub async fn begin(&self) -> Result<Tx, Tried> {
        self.begun(self.shared.store.begin(&self.claim)).await
    }

    /// The same with a savepoint at the beginning, for [`take_back`](Self::take_back).
    pub async fn begin_with_savepoint(&self) -> Result<Tx, Tried> {
        let begin = self.shared.store.begin_with_savepoint(&self.claim);
        self.begun(begin).await
    }

    async fn begun(&self, begin: Fut<'_, Result<Tx>>) -> Result<Tx, Tried> {
        let _saves = self.tally.measure(Phase::Save);
        self.shared
            .limited("begin a transaction", begin)
            .await
            .map_err(|e| match self.judge(e) {
                // No item has come to the database, so none is to blame.
                Tried::Data(e) | Tried::Failed(e) => {
                    Tried::Failed(refused("begin a transaction", e).into())
                }
                tried => tried,
            })
    }

    /// Has a function of the job work in a transaction, for as long as the database knows that (R15).
    pub async fn work_in<T>(
        &self,
        tx: &mut Tx,
        work: impl AsyncFnOnce(&mut Tx) -> Result<T>,
    ) -> Result<T> {
        let gone = self.shared.store.gone(tx);
        let work = async {
            // The answer about an earlier owner in this start can be late. Asked in here, because `select!` can let others go
            // first before it comes to this.
            self.may_be_called()?;
            self.shared.guard(work(tx)).await
        };
        tokio::select! {
            biased;
            worked = work => worked,
            why = gone => Err(Gone(why).into()),
        }
    }

    /// What an error of the function that works in a transaction means for it.
    pub fn judge(&self, error: BoxError) -> Tried {
        match self.shared.cause(&error) {
            Cause::Passing => Tried::Again(error),
            Cause::Data => Tried::Data(error),
            Cause::Other => Tried::Failed(error),
        }
    }

    /// The same for an error of the transaction itself. If it ends the step, it is not one of the
    /// function.
    fn refused(&self, what: &str, error: BoxError) -> Tried {
        match self.judge(error) {
            Tried::Failed(e) => Tried::Failed(refused(what, e).into()),
            tried => tried,
        }
    }

    /// For a function that has ended its transaction, or may have. What it has committed itself is still there, and it would
    /// do that once more. So this start does not call it again, whatever the job makes of the error (R20).
    fn never_again(&self, why: impl FnOnce() -> Error) -> Tried {
        let error = why();
        let why = self.shared.text(&error);
        lock(&self.shared.never_again).insert(self.which(), why);
        Tried::Failed(error.into())
    }

    /// Refuses a part whose function this start does not call again (R20).
    fn may_be_called(&self) -> Result<(), Error> {
        let never_again = lock(&self.shared.never_again).get(&self.which()).cloned();
        let Some(why) = never_again else {
            return Ok(());
        };
        let what = format!(
            "{}: this start does not call its function again: {why}",
            self.name()
        );
        Err(Error::new(ErrorKind::Misuse, what).placed())
    }

    /// Waits for what is left of the work of an earlier owner in this start. The job can have left it to a task of its own and
    /// come to the step once more. It was cut off when the part was given back, but not a function that keeps its thread busy,
    /// and not the question what a function has done to its transaction.
    async fn alone(&self) {
        let part = self.which();
        let goes_on = |active: &&mut Active| {
            let is_other = active.part == part && active.owner != self.claim.owner;
            is_other && active.until.is_none_or(|until| Instant::now() < until)
        };
        loop {
            let (ended, end) = oneshot::channel();
            match lock(&self.shared.active).iter_mut().find(goes_on) {
                Some(other) => other.waiting.push(ended),
                None => return,
            }
            // There is none if the job has put the question aside.
            let _ = timeout(self.shared.settings.lease, end).await;
        }
    }

    /// Says that the work on the part goes on, for as long as this lives.
    fn active(&self, until: Option<Instant>) -> Activity<'_> {
        let this = Active {
            part: self.which(),
            owner: self.claim.owner,
            until,
            waiting: vec![],
        };
        Activity::new(&self.shared.active, this)
    }

    /// What it means that a transaction cannot be committed.
    fn not_committed(&self, error: CommitError) -> Tried {
        match error {
            CommitError::NotOwner => {
                self.ownership.lost.set();
                Tried::Lost
            }
            CommitError::Ended => self.never_again(ended),
            CommitError::Undone(steps) => {
                let what = || {
                    let steps = names(&steps);
                    format!("{} is not done, because of step {steps}", self.name())
                };
                Tried::Failed(self.shared.undone(&steps, what).into())
            }
            CommitError::Refused(e) => self.refused("commit a transaction", e),
            CommitError::Unknown(e) => Tried::Again(e),
        }
    }

    /// For a question whether a function has ended its transaction. Nobody will ever know if the connection is lost, and
    /// then it was hardly the function. With any other error there is no reason to believe that (R20).
    fn no_answer(&self, question: impl FnOnce() -> String, error: BoxError) -> Tried {
        match self.shared.cause(&error) {
            Cause::Passing => Tried::Again(error),
            _ => self.never_again(|| refused(&question(), error)),
        }
    }

    /// As long as this lives, the work is not cut off because the part is lost, and the next owner in this start waits.
    fn saving(&self) -> (Vec<Counted>, Activity<'_>) {
        let around = self.and_around();
        let counted = around.map(|held| Counted::new(&held.saving)).collect();
        let until = Instant::now() + self.shared.settings.lease;
        (counted, self.active(Some(until)))
    }

    /// A save is not cut off. So the work ends here if the part was lost meanwhile. Otherwise it would go on until it has to wait for
    /// something, because nobody looks before that. A question about a transaction is not cut off either, but after that a function
    /// needs room for the next one, and gets none any more.
    fn unless_lost(&self, tried: Tried) -> Tried {
        match self.is_left() && !self.may_be_done() {
            true => Tried::Lost,
            false => tried,
        }
    }

    /// `judge` gets the answer as soon as it is there. The step can be cut off before the transaction is undone, and
    /// by then this start has to know what its function has done (R20).
    async fn check_and_undo(
        &self,
        mut tx: Tx,
        judge: impl FnOnce(Result<(), CommitError>) -> Tried,
    ) -> Tried {
        let _asking = self.saving();
        let _saves = self.tally.measure(Phase::Save);
        let limit = self.shared.settings.lease;
        let checked = self.shared.store.check(&mut tx, &self.claim);
        let checked = self.shared.says_if_slow(CHECK, limit, checked);
        match timeout(limit, checked).await {
            Ok(checked) => {
                let judged = judge(checked);
                self.undo(tx).await;
                judged
            }
            // There would be no answer to a rollback either. The transaction ends with its connection.
            Err(_) => judge(Err(CommitError::Unknown(NoAnswer(limit).into()))),
        }
    }

    pub async fn undo(&self, tx: Tx) {
        let limit = self.shared.settings.lease;
        let undone = self.shared.store.rollback(tx);
        let undone = self
            .shared
            .says_if_slow("undo a transaction", limit, undone);
        let _ = timeout(limit, undone).await;
    }

    /// Undoes a transaction in which a function of the job has failed, and says what that means.
    pub async fn fail(&self, tx: Tx, error: BoxError) -> Tried {
        // Nobody is there who could undo one that is gone.
        if error.is::<Gone>() {
            return self.judge(error);
        }
        let judged = self.check_and_undo(tx, |checked| self.failed(error, checked));
        judged.await
    }

    /// What it means that a function has failed, once the database has said what became of its transaction.
    fn failed(&self, error: BoxError, checked: Result<(), CommitError>) -> Tried {
        match checked {
            Err(CommitError::Ended) => self.never_again(|| ended().because(error)),
            Err(CommitError::NotOwner) => self.not_committed(CommitError::NotOwner),
            Err(CommitError::Unknown(e)) => {
                let question = || {
                    let failed = self.shared.text(&*error);
                    format!("{CHECK} after its function has failed: {failed}")
                };
                match self.no_answer(question, e) {
                    Tried::Again(_) => match self.judge(error) {
                        // Another owner may have written the same, and nobody knows whether there was one. Then the
                        // data is not to blame (R21).
                        Tried::Data(e) => Tried::Again(e),
                        tried => tried,
                    },
                    tried => tried,
                }
            }
            Ok(()) | Err(_) => self.judge(error),
        }
    }

    /// The same for a transaction with a savepoint at its beginning, if the data is to blame. Only what the function has done is undone.
    /// So the transaction comes back as new for the next call, unless the database cannot do that.
    pub async fn take_back(&self, mut tx: Tx, error: BoxError) -> (Tried, Option<Tx>) {
        let _asking = self.saving();
        let saves = self.tally.measure(Phase::Save);
        let limit = self.shared.settings.lease;
        let back = self.shared.store.back_to_savepoint(&mut tx, &self.claim);
        let back = self.shared.says_if_slow(BACK, limit, back);
        let Ok(back) = timeout(limit, back).await else {
            // As for any other question, the transaction ends with its connection.
            let no_answer = CommitError::Unknown(NoAnswer(limit).into());
            return (self.failed(error, Err(no_answer)), None);
        };
        drop(saves);
        let is_back = back.is_ok();
        // Nobody asks for room any more before the next call.
        let tried = self.unless_lost(self.failed(error, back));
        if is_back && matches!(tried, Tried::Data(_)) {
            return (tried, Some(tx));
        }
        self.undo(tx).await;
        (tried, None)
    }

    /// Ends a transaction in which something was done. Undoes it if that failed, else saves,
    /// commits, and finds out what became of it (R12, R16, R18).
    ///
    /// The database can have refused an item, and the function has gone on without it. Then `worked` is what it has said. If it
    /// refuses the transaction as well, this is why, and it is sure that nothing is saved (R21).
    pub async fn conclude(&self, tx: Tx, worked: Result<Option<BoxError>>, save: &Save) -> Tried {
        let refused = match worked {
            Ok(refused) => refused,
            Err(e) => return self.fail(tx, e).await,
        };
        let _saving = self.saving();
        self.unless_lost(self.commit(tx, save, refused).await)
    }

    async fn commit(&self, tx: Tx, save: &Save, refused: Option<BoxError>) -> Tried {
        let (shared, claim) = (&self.shared, &self.claim);
        let limit = shared.settings.lease;
        // Nobody knows when it is saved, only that it was not before this.
        let clocks = self.and_around().map(|held| &held.ownership.still);
        let began: Vec<_> = clocks.map(|clock| (clock, clock.now())).collect();
        let saves = self.tally.measure(Phase::Save);
        let saved = || {
            drop(saves);
            began.iter().for_each(|(clock, began)| clock.reset(*began));
            self.saved(save)
        };
        // The job can drop this before the answer comes.
        self.unknown.store(save.done, Relaxed);
        let answer = shared.store.commit(tx, claim, save);
        let answer = shared.says_if_slow("commit a transaction", limit, answer);
        let answer = timeout(limit, answer).await;
        let tried =
            match answer.unwrap_or_else(|_| Err(CommitError::Unknown(NoAnswer(limit).into()))) {
                Ok(()) => saved(),
                Err(CommitError::Unknown(e)) => {
                    let settle = || shared.store.settle(claim, save.seq);
                    match shared.insist(shared.stubborn(), SETTLE, settle).await {
                        Ok(Settled::Saved) => saved(),
                        Ok(Settled::NotSaved) => Tried::Again(e),
                        Ok(Settled::NotOwner) => self.not_committed(CommitError::NotOwner),
                        Err(e) => return Tried::Failed(e.into()),
                    }
                }
                Err(CommitError::Refused(e)) => match refused {
                    Some(item) => Tried::Data(item),
                    None => self.not_committed(CommitError::Refused(e)),
                },
                Err(e) => self.not_committed(e),
            };
        self.unknown.store(false, Relaxed);
        tried
    }

    fn saved(&self, save: &Save) -> Tried {
        lock(&self.trouble).take();
        self.shared.steps.saved(&self.claim.at.step, save.counts);
        let counts = save.counts;
        if enabled!(Level::DEBUG) {
            let position = save.position.as_ref();
            let position = position.map(|position| self.shared.shown(position));
            let position = position.as_ref().map(display);
            debug!(
                read = counts.read,
                written = counts.written,
                position,
                done = save.done,
                "saved"
            );
        }
        let mut numbers = Numbers::default();
        numbers.times.chunks = u64::from(save.position.is_some());
        // The steps inside of the part have counted theirs already.
        if save.inside.is_none() {
            numbers.counts = counts;
        }
        self.tally.add(numbers);
        // A note about items on their way out is no progress.
        if save.done || save.position.is_some() {
            let (step, part) = (&*self.claim.at.step, self.claim.part);
            self.shared
                .tell(Some(step), Some(part), None, || self.tally.take_new());
        }
        if save.done {
            self.done.store(true, Relaxed);
            self.forget();
            self.given_back.store(true, Relaxed);
            if !self.whole && !self.closed.load(Relaxed) {
                *lock(&self.rest) = Some(self.shared.busy());
            }
        }
        Tried::Saved
    }

    /// Saves in a transaction that holds nothing else.
    pub async fn save(&self, save: &Save) -> Result<(), Error> {
        let mut patience = self.shared.stubborn();
        let what = "save its state";
        loop {
            let tried = match self.begin().await {
                Ok(tx) => self.conclude(tx, Ok(None), save).await,
                Err(tried) => tried,
            };
            match tried {
                Tried::Saved => return Ok(()),
                Tried::Lost => return Err(lost()),
                Tried::Again(e) => {
                    let error = || unavailable(what, e).or_at(self.name());
                    self.tally.pause(patience.wait(error)).await?;
                }
                Tried::Data(e) | Tried::Failed(e) => {
                    return Err(refused(what, e).or_at(self.name()));
                }
            }
        }
    }

    /// The heartbeat does not renew its lease any more.
    fn forget(&self) {
        lock(&self.shared.owned).remove(&self.claim.owner);
    }

    /// Nobody works on the part here any more or on a step inside of it, also not a task that the job has left behind.
    fn leave(&self) {
        self.forget();
        self.ownership.leave();
        self.shared.leave(Some(self.claim.owner));
    }

    /// Lets others take the part at once.
    pub async fn give_back(&self) {
        self.leave();
        self.shared.release(self.claim.owner).await;
        // The job can drop the step before this.
        self.given_back.store(true, Relaxed);
    }

    /// The end of the work on the part here. Gives it back if the job has dropped the step.
    fn let_go(&self) {
        let was_closed = self.closed.load(Relaxed);
        self.close();
        if !self.whole && !was_closed && self.may_be_done() {
            let how = if self.is_done() { "is" } else { "may be" };
            let what = format!("{} {how} done", self.name());
            lock(&self.shared.cut_off).insert(self.which(), what);
        }
        if !self.given_back.swap(true, Relaxed) {
            self.leave();
            self.shared.release_later(self.claim.owner);
        }
    }
}

impl<Tx: Send + 'static> Drop for Held<Tx> {
    fn drop(&mut self) {
        self.let_go();
    }
}

/// Room for a transaction, for as long as this lives and the part is not given back.
pub(crate) struct InRoom<'a>(&'a Ownership);

impl Drop for InRoom<'_> {
    fn drop(&mut self) {
        self.0.leave_room();
    }
}

/// A part as long as a function of the job works on it. The function can have put its part somewhere where it
/// lives on after the job has dropped the step.
pub(crate) struct AtWork<'a, Tx: Send + 'static>(pub &'a Held<Tx>);

impl<Tx: Send + 'static> Drop for AtWork<'_, Tx> {
    fn drop(&mut self) {
        self.0.let_go();
    }
}

pub(crate) fn lost() -> Error {
    let what = "another process works on this part now, or this start has given it back";
    Error::new(ErrorKind::Lost, what)
}

pub(crate) fn ended() -> Error {
    Error::new(
        ErrorKind::Misuse,
        "the function has ended the transaction it was given",
    )
}
