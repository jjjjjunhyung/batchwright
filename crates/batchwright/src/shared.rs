//! What everything in one start has in common: the database, the leases, the names of the
//! steps, and the wish to stop.

use crate::error::{
    BoxError, Error, ErrorKind, Panicked, Result, Said, causes, chain, find, find_own, has,
    or_why_not,
};
use crate::log::{Instrument, debug, info, warn};
use crate::progress::{Phase, Tally, Watch};
use crate::steps::Steps;
use crate::store::{Cause, Claim, Fut, Room, StepId, StepInfo, Store, Take};
use futures_util::FutureExt;
use serde_json::Value;
use std::any::Any;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::error::Error as _;
use std::fmt;
use std::future::poll_fn;
use std::ops::RangeInclusive;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::AbortHandle;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

/// A part, by the name of its step and its number.
pub(crate) type Which = (Arc<str>, i32);

/// The times that can be set for a job, and all but the first one also for a step.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    /// How long an owner counts as alive without being heard of (R11), and how long one
    /// call to the database may take (R15).
    pub lease: Duration,
    /// How long a passing error is tried again (R19).
    pub patience: Duration,
    /// How long it waits between two of these tries, unless the database has said that it passes.
    pub pauses: Pauses,
    /// How long a part may go without saving anything (R15).
    pub stall_limit: Duration,
}

/// What a job does with a text about an error before it is stored or shown.
pub(crate) type Mask = Arc<dyn Fn(&str) -> String + Send + Sync>;

pub(crate) struct Shared<Tx: Send + 'static> {
    pub store: Arc<dyn Store<Tx = Tx>>,
    pub job: String,
    pub key: String,
    pub run: i64,
    pub start: i64,
    pub began: Instant,
    pub settings: Settings,
    pub mask: Option<Mask>,
    /// The same for what shows the data itself: the position of an item, and the key of the run.
    pub mask_data: Option<Mask>,
    /// How long the start may take to end after the wish to stop, if the job says so (R29).
    pub within: Option<Duration>,
    /// The function that wants to hear how far this start has come, until it panics (R38).
    pub watch: Option<Watch>,
    pub is_unwatched: AtomicBool,
    /// Whoever writes down what was done for the steps has this.
    pub noting: tokio::sync::Mutex<()>,
    /// Whether somebody was told that this does not work, and whether it never will.
    pub has_told_of_history: AtomicBool,
    pub is_forgotten: AtomicBool,
    /// The panics of functions of the job, in the order in which they came.
    panics: Mutex<Vec<Panic>>,
    /// How much longer a pause gets.
    pub dice: Dice,
    pub stop: Arc<Flag>,
    /// The steps that ended because of the wish to stop, and when the first one did.
    obeyed: Mutex<Option<(Instant, BTreeSet<Arc<str>>)>>,
    /// Whether a function of the job has asked, and was told of the wish to stop.
    pub told: AtomicBool,
    /// What went wrong with a part of a step, for a start that ends for another reason.
    pub failures: Mutex<BTreeMap<Which, String>>,
    /// The parts that are done, or may be, and whose functions were cut off after that.
    pub cut_off: Mutex<BTreeMap<Which, String>>,
    /// The parts whose function this start does not call again, and why.
    pub never_again: Mutex<BTreeMap<Which, String>>,
    /// What goes on for the parts at this moment.
    pub active: Mutex<Vec<Active>>,
    /// Since when no call has come through, if the last one did not.
    away: Mutex<Option<Instant>>,
    /// When somebody has heard last that the database does not answer (R32).
    silent: Mutex<Option<Instant>>,
    /// The first thing the program asked for that cannot be done.
    misused: Mutex<Option<String>>,
    pub steps: Arc<Steps>,
    /// How long the parts of each step at the top have waited for connections, all together, and nothing any more once somebody was told of
    /// it (R32).
    pub waited: Mutex<HashMap<Arc<str>, Option<Duration>>>,
    /// The parts this start owns, by owner number.
    pub owned: Mutex<HashMap<i64, Arc<Ownership>>>,
    /// The files that this start writes, and which step or part writes each (R34).
    files: Mutex<HashMap<PathBuf, String>>,
    /// Set when the function of the job is over.
    pub over: Flag,
    /// How many parts are being worked on right now.
    busy: watch::Sender<usize>,
    /// There is a part whose time is so short that [`tells`](crate::progress::tells) has to look for it earlier.
    pub is_short: Arc<Notify>,
}

/// A panic of a function of the job, kept until the start has noted its end (R5).
struct Panic {
    /// The error about it has the same, see [`Panicked`].
    number: i64,
    /// The step in which it was, and those around that. None if it was outside of all steps.
    steps: Vec<Arc<str>>,
    with: Box<dyn Any + Send>,
}

/// What the heartbeat knows about a part.
pub(crate) struct Ownership {
    pub lease: Duration,
    pub owner: i64,
    pub step: Arc<str>,
    pub part: i32,
    /// For errors.
    pub name: String,
    /// The parts around it.
    pub around: Vec<Arc<Ownership>>,
    pub lost: Flag,
    /// How long nothing was saved.
    pub still: Arc<Clock>,
    /// The save since which this was so long that somebody was told of it (R32).
    pub told: Mutex<Option<Instant>>,
    /// When the last call that renewed the lease began.
    pub renewed: Mutex<Option<Instant>>,
    /// Kept here and not with the function that works in the transaction, because the job can put that aside and never come back
    /// to it. Nobody else would get the room then.
    place: Mutex<Place>,
}

/// Whether a part has room for a transaction in which a function works (R15).
enum Place {
    None,
    /// The task that waits for it, and what stands still meanwhile.
    Waits(AbortHandle, #[allow(dead_code)] Stopped),
    #[allow(dead_code)] // It counts for as long as it is here.
    Has(Room),
    /// Nobody works on the part here any more. But a function that has not heard of it yet can still ask.
    Never,
}

impl Ownership {
    pub fn new(claim: &Claim, name: String, limit: Duration, around: Vec<Arc<Ownership>>) -> Self {
        Ownership {
            name,
            lease: claim.lease,
            owner: claim.owner,
            step: Arc::clone(&claim.at.step),
            part: claim.part,
            around,
            lost: Flag::default(),
            still: Arc::new(Clock::new(limit)),
            told: Mutex::default(),
            renewed: Mutex::default(),
            place: Mutex::new(Place::None),
        }
    }

    /// Nobody works on it here any more.
    pub fn leave(&self) {
        self.lost.set();
        self.enter(Place::Never);
    }

    /// Takes this instead of what it has. Returns whether it can, because after [`Place::Never`] nothing comes.
    fn enter(&self, next: Place) -> bool {
        let mut place = lock(&self.place);
        if let Place::Never = *place {
            return false;
        }
        if let Place::Waits(task, _) = std::mem::replace(&mut *place, next) {
            task.abort();
        }
        true
    }

    /// Takes the room, if somebody still works on the part.
    pub fn has_room(&self, room: Room) -> bool {
        self.enter(Place::Has(room))
    }

    /// Waits for room in a task of its own, and says when it is there. Nothing can be saved for the part until then, nor for
    /// those around it, so their clocks stand still. `None` if nobody works on it any more.
    pub fn wait_for_room<Tx: Send + 'static>(
        self: &Arc<Self>,
        store: Arc<dyn Store<Tx = Tx>>,
        is_urgent: bool,
    ) -> Option<Arc<Notify>> {
        let parts = std::iter::once(self).chain(&self.around);
        let stopped = Stopped::new(parts.map(|part| Arc::clone(&part.still)));
        let there = Arc::new(Notify::new());
        let (its, told) = (Arc::clone(self), Arc::clone(&there));
        let mut place = lock(&self.place);
        if let Place::Never = *place {
            return None;
        }
        let waits = tokio::spawn(async move {
            let room = store.room(is_urgent).await;
            let mut place = lock(&its.place);
            // If not, nobody wants it any more.
            if matches!(*place, Place::Waits(..)) {
                *place = Place::Has(room);
                told.notify_one();
            }
        });
        *place = Place::Waits(waits.abort_handle(), stopped);
        Some(there)
    }

    /// Gives the room back, or does not wait for it any more.
    pub fn leave_room(&self) {
        self.enter(Place::None);
    }
}

impl Ticking {
    /// What the clock shows. It is behind the real time by all that it stood still.
    fn now(&self) -> Instant {
        let now = match self.stops {
            0 => Instant::now(),
            _ => self.stopped,
        };
        now - self.stood
    }

    fn elapsed(&self) -> Duration {
        self.now().saturating_duration_since(self.since)
    }
}

/// These clocks stand still for as long as it lives.
struct Stopped(Vec<Arc<Clock>>);

impl Stopped {
    fn new(clocks: impl Iterator<Item = Arc<Clock>>) -> Self {
        let clocks: Vec<_> = clocks.collect();
        clocks.iter().for_each(|clock| clock.stop());
        Stopped(clocks)
    }
}

impl Drop for Stopped {
    fn drop(&mut self) {
        self.0.iter().for_each(|clock| clock.go_on());
    }
}

/// How long it is since something happened, without the time in which it stood still. Once this was too long, it stays so.
pub(crate) struct Clock {
    pub limit: Duration,
    now: Mutex<Ticking>,
    goes_on: Notify,
}

struct Ticking {
    /// What it showed when that happened.
    since: Instant,
    /// How many want it to stand still, and since when it does if there are any.
    stops: usize,
    stopped: Instant,
    /// How long it has stood still before.
    stood: Duration,
}

impl Clock {
    pub fn new(limit: Duration) -> Self {
        let now = Instant::now();
        Clock {
            limit,
            now: Mutex::new(Ticking {
                since: now,
                stops: 0,
                stopped: now,
                stood: Duration::ZERO,
            }),
            goes_on: Notify::new(),
        }
    }

    /// What it shows now, for [`reset`](Self::reset).
    pub fn now(&self) -> Instant {
        lock(&self.now).now()
    }

    /// What it showed when that happened, and how long ago that is.
    pub fn since(&self) -> (Instant, Duration) {
        let its = lock(&self.now);
        (its.since, its.elapsed())
    }

    /// Whether it was too long.
    pub fn is_over(&self) -> bool {
        lock(&self.now).elapsed() >= self.limit
    }

    /// Waits until this is so. Looks at the time whenever it is asked, because a timer is late if something has kept the thread.
    pub async fn over(&self) {
        loop {
            // Before the look, so that nothing gets lost in between.
            let goes_on = self.goes_on.notified();
            let (elapsed, stands_still) = {
                let its = lock(&self.now);
                (its.elapsed(), its.stops > 0)
            };
            if elapsed >= self.limit {
                return;
            }
            let mut waits = pin!(async {
                match stands_still {
                    true => goes_on.await,
                    false => sleep(self.limit - elapsed).await,
                }
            });
            poll_fn(|cx| match self.is_over() {
                true => Poll::Ready(()),
                false => waits.as_mut().poll(cx),
            })
            .await;
        }
    }

    /// It has happened, and not before the clock showed `at`. This is not the time at which somebody comes to say so, because the
    /// process can stand still in between. If that took too long, nothing changes: whoever comes back to a part whose time was
    /// up has to hear of it, also if a step inside of it has saved something since then.
    pub fn reset(&self, at: Instant) {
        let mut its = lock(&self.now);
        if its.elapsed() < self.limit {
            its.since = its.since.max(at);
        }
    }

    fn stop(&self) {
        let mut its = lock(&self.now);
        if its.stops == 0 {
            its.stopped = Instant::now();
        }
        its.stops += 1;
    }

    fn go_on(&self) {
        let mut its = lock(&self.now);
        its.stops -= 1;
        if its.stops == 0 {
            let stood = its.stopped.elapsed();
            its.stood += stood;
            self.goes_on.notify_waiters();
        }
    }
}

/// Something that happens once, and when it did.
#[derive(Default)]
pub(crate) struct Flag(watch::Sender<Option<Instant>>);

impl Flag {
    pub fn set(&self) {
        self.0.send_if_modified(|at| {
            let is_first = at.is_none();
            at.get_or_insert_with(Instant::now);
            is_first
        });
    }

    pub fn since(&self) -> Option<Instant> {
        *self.0.borrow()
    }

    pub fn is_set(&self) -> bool {
        self.since().is_some()
    }

    pub async fn wait(&self) {
        // The sender lives as long as `self`, so this only ends with the flag.
        let _ = self.0.subscribe().wait_for(Option::is_some).await;
    }
}

/// A lock that a panic elsewhere does not take away: what it guards is always whole.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A number that nobody has had before. Never 0, which stands for nobody.
pub(crate) fn random() -> i64 {
    loop {
        let number = getrandom::u64().expect("the system gives no random numbers") >> 1;
        if number != 0 {
            return number as i64;
        }
    }
}

/// The database did not answer in time.
#[derive(Debug)]
pub(crate) struct NoAnswer(pub Duration);

impl fmt::Display for NoAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the database did not answer within {:?}", self.0)
    }
}

impl std::error::Error for NoAnswer {}

/// An error of a statement of the engine that passes, although it would not for one of a function.
#[derive(Debug)]
pub(crate) struct OfTheEngine(pub BoxError);

impl fmt::Display for OfTheEngine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for OfTheEngine {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// The database does not know the transaction of a function any more.
#[derive(Debug)]
pub(crate) struct Gone(pub BoxError);

impl fmt::Display for Gone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for Gone {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// What others may see of the data itself, in a log or in a table (R31).
pub(crate) fn shown(mask: &Option<Mask>, data: &str) -> String {
    match mask {
        Some(mask) => or_why_not(|| mask(data)),
        None => data.into(),
    }
}

/// Whose fault an error of a function of the job is. The second one is what the database has to say about it.
pub(crate) fn cause_of(error: &BoxError, in_database: Cause) -> Cause {
    // What the program does wrong does not pass, also if such an error has a passing one in it or is marked as one.
    let mut own = causes(&**error).filter_map(|e| e.downcast_ref::<Error>());
    if own.any(|e| e.kind() == ErrorKind::Misuse) || has::<Panicked>(&**error) {
        return Cause::Other;
    }
    if let Some(said) = find_own::<Said>(&**error) {
        return said.cause;
    }
    // Also those that another job, which the function has run, has tried for as long as it could.
    let has_passed = find::<Said>(&**error).is_some_and(|said| said.cause == Cause::Passing);
    if has_passed
        || has::<NoAnswer>(&**error)
        || has::<Gone>(&**error)
        || has::<OfTheEngine>(&**error)
    {
        return Cause::Passing;
    }
    match in_database {
        // It is about an item of that job.
        Cause::Data if has::<Error>(&**error) => Cause::Other,
        Cause::Other if got_no_answer(&**error) || crate::is_passing_elsewhere(&**error) => {
            Cause::Passing
        }
        cause => cause,
    }
}

/// The beginning of a text that is about to be stored. No database stores the character 0.
pub(crate) fn short(text: &str) -> String {
    let start = text.chars().take(4_000);
    start
        .map(|c| if c == '\0' { '\u{fffd}' } else { c })
        .collect()
}

impl<Tx: Send + 'static> Shared<Tx> {
    pub fn new(store: Arc<dyn Store<Tx = Tx>>, job: &str, key: &str, settings: Settings) -> Self {
        Shared {
            store,
            job: job.into(),
            key: key.into(),
            run: 0,
            start: random(),
            began: Instant::now(),
            settings,
            mask: None,
            mask_data: None,
            within: None,
            watch: None,
            is_unwatched: AtomicBool::new(false),
            noting: tokio::sync::Mutex::default(),
            has_told_of_history: AtomicBool::new(false),
            is_forgotten: AtomicBool::new(false),
            panics: Mutex::default(),
            dice: Dice::new(None),
            stop: Arc::default(),
            obeyed: Mutex::default(),
            told: AtomicBool::new(false),
            failures: Mutex::default(),
            cut_off: Mutex::default(),
            never_again: Mutex::default(),
            active: Mutex::default(),
            away: Mutex::default(),
            silent: Mutex::default(),
            misused: Mutex::default(),
            steps: Arc::default(),
            waited: Mutex::default(),
            owned: Mutex::default(),
            files: Mutex::default(),
            over: Flag::default(),
            busy: watch::Sender::new(0),
            is_short: Arc::default(),
        }
    }

    pub fn cause(&self, error: &BoxError) -> Cause {
        cause_of(error, self.cause_in_database(error))
    }

    /// Whether the database has failed, and neither the data is to blame nor does it pass.
    pub fn is_broken(&self, error: &BoxError) -> bool {
        self.store.cause(&**error) == Some(Cause::Other)
    }

    /// The same, but only if the error is one of the database.
    pub fn cause_in_database(&self, error: &BoxError) -> Cause {
        if error.is::<NoAnswer>() || error.is::<Gone>() || error.is::<OfTheEngine>() {
            Cause::Passing
        } else {
            self.store.cause(&**error).unwrap_or(Cause::Other)
        }
    }

    /// An error and its causes in one line, in the words of the store.
    pub fn text(&self, error: &(dyn std::error::Error + 'static)) -> String {
        chain(error, |error| self.store.words(error))
    }

    /// The same, short enough to be stored, and without what the job does not want to have there.
    pub fn reason(&self, error: &(dyn std::error::Error + 'static)) -> String {
        self.stored(&self.text(error))
    }

    /// For whoever watches the job (R32). Gives the error back.
    pub fn says_it_failed(&self, error: Error) -> Error {
        let (run, start) = ((self.run != 0).then_some(self.run), self.start);
        let elapsed_ms = millis(self.began.elapsed());
        let is_stopped = error.kind() == ErrorKind::Stopped;
        if is_stopped && error.source().is_none() {
            info!(run, start, elapsed_ms, "the start was stopped");
            return error;
        }
        let what = match is_stopped {
            // Something else went wrong in it (R29).
            true => "the start was stopped",
            false => "the start has failed",
        };
        let error_text = self.reason(&error);
        warn!(run, start, elapsed_ms, error = error_text, "{what}");
        error
    }

    /// What is stored for a text about an error.
    pub fn stored(&self, text: &str) -> String {
        match &self.mask {
            Some(mask) => short(&or_why_not(|| mask(text))),
            None => short(text),
        }
    }

    /// The position of an item as others may see it, in a log and in the table of what was set aside.
    pub fn shown(&self, position: &Value) -> Value {
        if self.mask_data.is_none() {
            return position.clone();
        }
        let shown = shown(&self.mask_data, &position.to_string());
        serde_json::from_str(&shown).unwrap_or(Value::String(shown))
    }

    /// The same for the text of a record that is kept.
    pub fn shown_text(&self, text: &str) -> String {
        match &self.mask_data {
            Some(mask) => mask(text),
            None => text.into(),
        }
    }

    /// Calls a function of the job. If it panics, that is an error of the function, and the panic is kept for the end of the start. Around
    /// each function, and not around the whole part, so that the engine can still ask what became of its transaction (R20).
    pub fn guard<T>(
        &self,
        work: impl Future<Output = Result<T>>,
    ) -> impl Future<Output = Result<T>> {
        let worked = self.caught(work);
        worked.map(|worked| worked.unwrap_or_else(|panicked| Err(panicked.into())))
    }

    /// The same for a function that returns at once.
    pub fn guard_now<T>(&self, work: impl FnOnce() -> T) -> Result<T> {
        catch_unwind(AssertUnwindSafe(work)).map_err(|with| self.panicked(with).into())
    }

    /// The same for work of the engine that has code of the job in it. Steps can be inside of steps, and an `async fn` would have room for
    /// the work twice.
    pub fn caught<T>(
        &self,
        work: impl Future<Output = T>,
    ) -> impl Future<Output = Result<T, Panicked>> {
        let worked = AssertUnwindSafe(work).catch_unwind();
        worked.map(|worked| worked.map_err(|with| self.panicked(with)))
    }

    fn panicked(&self, with: Box<dyn Any + Send>) -> Panicked {
        let number = random();
        let panicked = Panicked::new(&*with, number);
        lock(&self.panics).push(Panic {
            number,
            steps: vec![],
            with,
        });
        panicked
    }

    /// Notes in which step the panic was that an error is about, if it is about one. The first one to say so is the step itself.
    pub fn panicked_in(&self, error: &Error, steps: impl Iterator<Item = Arc<str>>) {
        let Some(Panicked { number, .. }) = find(error) else {
            return;
        };
        let mut panics = lock(&self.panics);
        let its = |panic: &&mut Panic| panic.number == *number && panic.steps.is_empty();
        if let Some(panic) = panics.iter_mut().find(its) {
            panic.steps = steps.collect();
        }
    }

    /// The panic that goes on, now that the start has noted its end. None if the start was asked to stop, or if the job has gone on after
    /// each of them: the step is done all the same, or the job does without it (R5).
    pub fn goes_on<T>(&self, ended: &Result<T, Error>) -> Option<Box<dyn Any + Send>> {
        let panics = std::mem::take(&mut *lock(&self.panics));
        let is_over = |panic: &Panic| {
            let mut steps = panic.steps.iter();
            ended.is_ok() || steps.any(|step| self.steps.is_done(step))
        };
        let (over, left): (Vec<_>, Vec<_>) = panics.into_iter().partition(is_over);
        if let Some(Panic { steps, with, .. }) = over.first() {
            let error = self.stored(&Panicked::new(&**with, 0).to_string());
            let step = steps.first().map(|step| &**step);
            warn!(step, error, "a function panicked, and the job has gone on");
        }
        let was_stopped = |e: &Error| e.kind() == ErrorKind::Stopped;
        let first = left.into_iter().next();
        first
            .filter(|_| !ended.as_ref().is_err_and(was_stopped))
            .map(|panic| panic.with)
    }

    /// For steps that are not done when what is around them ends (R4). If this start has seen
    /// them done, the database has lost them (R12).
    pub fn undone(&self, steps: &[String], what: impl FnOnce() -> String) -> Error {
        let seen: Vec<_> = steps
            .iter()
            .filter(|step| self.steps.was_done(step))
            .collect();
        if seen.is_empty() {
            Error::new(ErrorKind::Unfinished, what()).placed()
        } else {
            let what = format!(
                "the database does not have step {} any more as this start has seen it, so it has lost its last \
                 commits, probably in a failover. The next start does the step again",
                names(seen)
            );
            Error::new(ErrorKind::Database, what).placed()
        }
    }

    /// For something the program asked for that cannot be done. It is no step that could be found
    /// undone at the end, so it is noted here, and the job cannot hide it (R30).
    pub fn misuse(&self, what: String) -> Error {
        lock(&self.misused).get_or_insert_with(|| what.clone());
        Error::new(ErrorKind::Misuse, what).placed()
    }

    /// The error for what [`misuse`](Self::misuse) has noted.
    pub fn misused(&self) -> Option<Error> {
        let what = lock(&self.misused).take()?;
        Some(Error::new(ErrorKind::Misuse, what).placed())
    }

    /// Notes who writes a file. Returns who does so already, if that is somebody else.
    pub fn writes(&self, file: PathBuf, who: &str) -> Option<String> {
        let mut files = lock(&self.files);
        let first = files.entry(file).or_insert_with(|| who.into());
        (first != who).then(|| first.clone())
    }

    pub fn patience(&self) -> Patience<'_> {
        Patience {
            stop: &self.stop,
            speaker: self,
            dice: &self.dice,
            grace: Some(Duration::ZERO),
            total: self.settings.patience,
            since: None,
            failing: None,
            quick: 0,
            pauses: self.settings.pauses,
            failed: 0,
        }
    }

    /// For what is lost if it cannot be saved, even if the start was asked to stop.
    pub fn stubborn(&self) -> Patience<'_> {
        Patience {
            grace: None,
            ..self.patience()
        }
    }

    /// For the end of the start. Whoever asked it to stop may not wait for longer than that.
    pub fn parting(&self) -> Patience<'_> {
        Patience {
            grace: Some(self.within.unwrap_or(self.settings.lease / 2)),
            ..self.patience()
        }
    }

    /// Until when the chunks that are being worked on have to come to their end, once the start was asked to stop (R29). The rest of the
    /// time is for giving the parts back and for noting the end.
    pub fn work_until(&self, asked: Instant) -> Instant {
        match self.within {
            Some(within) => asked + within * 9 / 10,
            None => asked + self.settings.lease / 2,
        }
    }

    /// Does this until the time for the work after the wish to stop is over, if the job has set one (R29). Nothing if it was not done by then.
    pub async fn in_time<T>(&self, mut work: Pin<&mut impl Future<Output = T>>) -> Option<T> {
        let is_over = async {
            self.stop.wait().await;
            match self.stop.since() {
                Some(asked) if self.within.is_some() => sleep_until(self.work_until(asked)).await,
                _ => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            worked = work.as_mut() => Some(worked),
            () = is_over => None,
        }
    }

    /// Says what is cut off now.
    pub fn cut_off(&self) -> Error {
        let owned: Vec<_> = lock(&self.owned).values().map(Arc::clone).collect();
        let is_around = |part: &Arc<Ownership>| {
            let mut around = owned.iter().flat_map(|inner| &inner.around);
            around.any(|around| Arc::ptr_eq(around, part))
        };
        let parts = owned.iter().filter(|part| !is_around(part));
        let mut all: Vec<_> = parts.map(|part| part.name.clone()).collect();
        let called = self.steps.at_work().into_iter();
        let called = called.filter(|step| step.is_called);
        all.extend(called.map(|step| format!("the function for `{}`", step.step)));
        all.sort();
        let what = match all.is_empty() {
            true => "the function of the job".into(),
            false => list(all),
        };
        let time = self.within.unwrap_or_default();
        let why = format!(
            "{what} did not come to an end in time, and was cut off (`stop_within`, {time:?})"
        );
        stopped().because(why)
    }

    /// One call to the database, with a time limit (R15). `what` is the call in words that go behind "cannot".
    pub async fn limited<T>(&self, what: &str, call: impl Future<Output = Result<T>>) -> Result<T> {
        self.limited_to(what, self.settings.lease, call).await
    }

    pub async fn limited_to<T>(
        &self,
        what: &str,
        limit: Duration,
        call: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let answer = timeout(limit, self.says_if_slow(what, limit, call))
            .await
            .unwrap_or_else(|_| Err(NoAnswer(limit).into()));
        match &answer {
            Err(e) if self.cause_in_database(e) == Cause::Passing => {
                lock(&self.away).get_or_insert_with(Instant::now);
            }
            _ => *lock(&self.away) = None,
        }
        answer
    }

    /// Waits for the answer to a call, and says so once if that takes long (R32). `limit` is when it is given up.
    pub async fn says_if_slow<T>(
        &self,
        what: &str,
        limit: Duration,
        call: impl Future<Output = T>,
    ) -> T {
        let (mut call, asked) = (pin!(call), Instant::now());
        let long = LONG_FOR_A_CALL.min(limit / 2);
        if let Some(answer) = waits_for(long, call.as_mut()).await {
            return answer;
        }
        self.says_it_is_slow(what, asked);
        call.await
    }

    fn says_it_is_slow(&self, what: &str, asked: Instant) {
        let after_ms = millis(asked.elapsed());
        if WAITING.contains(&what) {
            warn!(what, after_ms, "waits for another transaction to end");
        } else {
            warn!(what, after_ms, "the database does not answer");
            *lock(&self.silent) = Some(Instant::now());
        }
    }

    /// Since when the database has been away, if the last call did not come through.
    pub fn away(&self) -> Option<Instant> {
        *lock(&self.away)
    }

    /// A call that can be made more than once, and that loses nothing if it does not work. Passing
    /// errors are tried again (R19). If the database is away already, this has no time of its own.
    /// So a start that has lost its database comes to its end, no matter how many steps are around
    /// the one that noticed it.
    pub async fn call<'a, T>(
        &self,
        what: &str,
        call: impl Fn() -> Fut<'a, Result<T>>,
    ) -> Result<T, Error> {
        self.insist(self.asking(), what, call).await
    }

    /// For what only asks. All of these share the time since the database was heard of last (R19).
    pub fn asking(&self) -> Patience<'_> {
        self.patience().counted_from(self.away())
    }

    pub async fn insist<'a, T>(
        &self,
        mut patience: Patience<'_>,
        what: &str,
        call: impl Fn() -> Fut<'a, Result<T>>,
    ) -> Result<T, Error> {
        loop {
            match self.limited(what, call()).await {
                Ok(answer) => return Ok(answer),
                Err(e) if self.cause(&e) == Cause::Passing => {
                    patience.wait(|| unavailable(what, e)).await?;
                }
                Err(e) => return Err(refused(what, e)),
            }
        }
    }

    /// Takes a part, unless one of the steps in `seen` got lost. The job can drop the step while the
    /// call is on its way, so it has a task of its own.
    pub async fn take(
        self: &Arc<Self>,
        at: &StepId,
        except: Vec<i32>,
        seen: Vec<String>,
    ) -> Result<Take, Error> {
        let (shared, at) = (Arc::clone(self), at.clone());
        let (send, answer) = oneshot::channel();
        let take = async move {
            // The same number for every try, so that a lost answer does not lose the part.
            let (owner, lease) = (random(), shared.settings.lease);
            let take = || {
                let store = &shared.store;
                store.take(&at, shared.start, owner, lease, &except, &seen)
            };
            let taken = shared.call("take a part", take).await;
            if taken.is_err() {
                // An answer that was lost can have said that there is one, and nobody would know of it.
                shared.release_later(owner);
            }
            let taken = Some(taken);
            // Dropped if nobody waits for it any more, here or in the channel.
            let _ = send.send(Answer {
                shared,
                owner,
                taken,
            });
        };
        tokio::spawn(take.in_current_span());
        let answer = answer.await.ok();
        let taken = answer.and_then(|mut answer| answer.taken.take());
        taken.unwrap_or_else(|| {
            let what = "the runtime ended while a part was taken";
            Err(Error::new(ErrorKind::Unavailable, what))
        })
    }

    /// Gives a part back. If this does not work in half a lease, others wait for the rest of it.
    pub async fn release(&self, owner: i64) {
        let lease = self.settings.lease;
        let release = || self.store.release(owner);
        let patience = self.stubborn().at_most(lease / 10);
        let release = self.insist(patience, "give a part back", release);
        let _ = timeout(lease / 2, release).await;
    }

    /// The same if nobody can wait for it.
    pub fn release_later(self: &Arc<Self>, owner: i64) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let shared = Arc::clone(self);
            runtime.spawn(async move { shared.release(owner).await });
        }
    }

    /// Ends what is still worked on inside of the part of this owner, or anywhere, and gives it back. The job has left it
    /// to a task of its own.
    pub fn leave(self: &Arc<Self>, around: Option<i64>) {
        let mut left = vec![];
        lock(&self.owned).retain(|owner, part| {
            let is_around = |around| part.around.iter().any(|part| part.owner == around);
            let stays = around.is_some_and(|around| !is_around(around));
            if !stays {
                part.leave();
                left.push(*owner);
            }
            stays
        });
        for owner in left {
            self.release_later(owner);
        }
    }

    /// Counts as being worked on until it is dropped.
    pub fn busy(&self) -> Counted {
        Counted::new(&self.busy)
    }

    /// Every error of a step passes through here. If it is about the wish to stop, it can make
    /// the job drop whatever runs beside, so it is held back until that has come to the end of
    /// its chunk, too (R29). All steps together wait for half a lease, because whoever asked may
    /// not wait longer than that, and the parts have to be given back.
    pub async fn obey(&self, at: &StepId, error: Error) -> Error {
        if error.kind() == ErrorKind::Stopped {
            let since = {
                let mut obeyed = lock(&self.obeyed);
                let (since, steps) =
                    obeyed.get_or_insert_with(|| (Instant::now(), BTreeSet::new()));
                steps.insert(Arc::clone(&at.step));
                *since
            };
            let until = match self.stop.since() {
                // The function of the job ends with these steps then.
                Some(asked) if self.within.is_some() => self.work_until(asked),
                _ => since + self.settings.lease / 2,
            };
            let mut busy = self.busy.subscribe();
            let _ = timeout_at(until, busy.wait_for(|n| *n == 0)).await;
        }
        error.or_at(format_args!("step `{}`", at.step))
    }

    /// Whether something is left undone because of the wish to stop.
    pub fn obeyed(&self) -> bool {
        let obeyed = lock(&self.obeyed);
        let mut steps = obeyed.iter().flat_map(|(_, steps)| steps);
        steps.any(|step| !self.steps.is_done(step))
    }

    /// Whether an error can come of the wish to stop, whatever the job made of it. No item is to blame
    /// for one from now on (R29).
    pub fn may_be_stopping(&self) -> bool {
        self.told.load(Relaxed) || self.obeyed()
    }

    /// An error about the wish to stop, together with what went wrong beside it. The job may have
    /// dropped a step before it heard of its error (R29).
    pub fn with_failures(&self, stop: Error) -> Error {
        let mut said = self.text(&stop);
        let mut all: Vec<_> = stop.source().map(|e| self.text(e)).into_iter().collect();
        for ((step, _), failure) in &*lock(&self.failures) {
            if !self.steps.is_done(step) && !said.contains(failure) {
                said += failure;
                all.push(failure.clone());
            }
        }
        match all.is_empty() {
            true => stop,
            false => stopped().because(all.join("; ")),
        }
    }

    /// What was left out after the work of a part. No later start does it, and none hears of it, so
    /// this one says so, whatever else it ends with (R14).
    pub fn with_rest<T>(&self, ended: Result<T, Error>) -> Result<T, Error> {
        let cut_off = std::mem::take(&mut *lock(&self.cut_off));
        if cut_off.is_empty() {
            return ended;
        }
        // All of them, because nobody else names them.
        let parts: Vec<_> = cut_off.into_values().collect();
        let what = parts.join(", ") + ", but its function was cut off after that";
        Err(match ended {
            Ok(_) => Error::new(ErrorKind::Unfinished, what).placed(),
            Err(e) => Error::new(e.kind(), what).placed().because(e),
        })
    }
}

/// What `take` said, on its way to the step. If that is dropped before it has read this, nobody knows of
/// the part, and it is given back.
struct Answer<Tx: Send + 'static> {
    shared: Arc<Shared<Tx>>,
    owner: i64,
    taken: Option<Result<Take, Error>>,
}

impl<Tx: Send + 'static> Drop for Answer<Tx> {
    fn drop(&mut self) {
        if let Some(Ok(Take::Part(_))) = self.taken {
            self.shared.release_later(self.owner);
        }
    }
}

/// Counts as one more until it is dropped.
pub(crate) struct Counted(watch::Sender<usize>);

impl Counted {
    pub fn new(count: &watch::Sender<usize>) -> Self {
        count.send_modify(|n| *n += 1);
        Counted(count.clone())
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

/// Work on a part that goes on at this moment: a thread is busy with it, or it waits for an answer of the database.
pub(crate) struct Active {
    pub part: Which,
    pub owner: i64,
    /// The answer does not count any more after that.
    pub until: Option<Instant>,
    /// Those that wait for the end hear of it when these are dropped.
    pub waiting: Vec<oneshot::Sender<()>>,
}

/// Says so for as long as it lives.
pub(crate) struct Activity<'a> {
    all: &'a Mutex<Vec<Active>>,
    owner: i64,
    until: Option<Instant>,
}

impl<'a> Activity<'a> {
    pub fn new(all: &'a Mutex<Vec<Active>>, this: Active) -> Self {
        let (owner, until) = (this.owner, this.until);
        lock(all).push(this);
        Activity { all, owner, until }
    }
}

impl Drop for Activity<'_> {
    fn drop(&mut self) {
        let mut all = lock(self.all);
        let this = all
            .iter()
            .position(|active| (active.owner, active.until) == (self.owner, self.until));
        this.map(|this| all.swap_remove(this));
    }
}

pub(crate) fn stopped() -> Error {
    Error::new(ErrorKind::Stopped, "the start was asked to stop").placed()
}

impl<Tx: Send + 'static> Shared<Tx> {
    /// Calls a function of the job again and again for as long as its error is a passing one (R19). `phase` is what it does.
    pub async fn persist<T>(
        &self,
        (tally, phase): (&Tally, Phase),
        mut patience: Patience<'_>,
        what: impl Fn() -> String,
        mut work: impl AsyncFnMut() -> Result<T>,
    ) -> Result<T, Error> {
        loop {
            let works = tally.measure(phase);
            let worked = self.guard(work()).await;
            drop(works);
            match worked {
                Ok(value) => return Ok(value),
                Err(e) if self.cause(&e) == Cause::Passing => {
                    let wait = patience.wait(|| self.stayed(what(), e));
                    tally.pause(wait).await?;
                }
                Err(e) => return Err(Error::from_work(what, e)),
            }
        }
    }

    /// For a passing error that did not pass in all the time there was.
    pub fn stayed(&self, what: String, error: BoxError) -> Error {
        let kind = match self.cause_in_database(&error) {
            Cause::Passing => ErrorKind::Unavailable,
            _ => ErrorKind::Function,
        };
        match error.downcast::<Error>() {
            Ok(own) => own.or_at(what),
            Err(other) => Error::new(kind, what).because(other).placed(),
        }
    }
}

/// An error of the database. One of the engine's own stays what it is.
pub(crate) fn refused(what: &str, error: BoxError) -> Error {
    of_the_database(ErrorKind::Database, what, error)
}

/// The same for one that passes, if it has not done so in time.
pub(crate) fn unavailable(what: &str, error: BoxError) -> Error {
    of_the_database(ErrorKind::Unavailable, what, error)
}

fn of_the_database(kind: ErrorKind, what: &str, error: BoxError) -> Error {
    match error.downcast::<Error>() {
        Ok(own) => *own,
        Err(other) => Error::new(kind, format!("cannot {what}")).because(other),
    }
}

/// Whether a call got no answer, no matter to what: the connection was refused or lost, there was no way to the host or no free port
/// for it, or it took too long.
fn got_no_answer(error: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind::*;
    let lost = [
        ConnectionRefused,
        ConnectionReset,
        ConnectionAborted,
        NotConnected,
        BrokenPipe,
        TimedOut,
        UnexpectedEof,
        AddrNotAvailable,
        HostUnreachable,
        NetworkUnreachable,
        NetworkDown,
    ];
    causes(error).any(|e| {
        let words = || or_why_not(|| e.to_string());
        match e.downcast_ref::<std::io::Error>() {
            // The standard library has a kind for a name that cannot be looked up, but does not let anybody see it.
            Some(e) => lost.contains(&e.kind()) || words().starts_with(NO_SUCH_NAME),
            None => e.is::<Elapsed>() || NO_ANSWER.contains(&&*words()) && !is_text(e),
        }
    })
}

/// Whether an error is nothing but a text. So a function can say with `.map_err(|e| e.to_string())` that the item is to blame.
fn is_text(error: &(dyn std::error::Error + 'static)) -> bool {
    format!("{error:?}") == format!("{:?}", error.to_string())
}

/// How the standard library begins to say that the name of a host was not found.
const NO_SUCH_NAME: &str = "failed to lookup address information";

/// The same said by the HTTP clients, whose types are not known here: hyper if a server closes the connection before it
/// has answered, and reqwest after its time limit.
const NO_ANSWER: [&str; 2] = [
    "connection closed before message completed",
    "operation timed out",
];

/// After this time somebody who watches the job hears that a call has no answer yet.
const LONG_FOR_A_CALL: Duration = Duration::from_secs(5);
/// The same if functions have waited so long for a connection, all of one step together.
pub(crate) const LONG_FOR_A_CONNECTION: Duration = Duration::from_secs(5);
/// A start asks for a sign of life so long after the last one. Together with the time above this is less than 10 seconds.
const ASKS_AFTER: Duration = Duration::from_secs(4);

pub(crate) const SETTLE: &str = "find out what became of a commit";
pub(crate) const GO_ON: &str = "note that the job goes on without a step";
/// These calls wait until another transaction has ended. That says nothing about the database.
const WAITING: [&str; 2] = [SETTLE, GO_ON];

/// How long something took, as a number for whoever watches the job.
pub(crate) fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// The names of steps for an error, such as "`load`, `sum`".
pub(crate) fn names<T: fmt::Display>(steps: impl IntoIterator<Item = T>) -> String {
    list(steps.into_iter().map(|step| format!("`{step}`")))
}

/// `1, 2, 3 and 4 more`
pub(crate) fn list<T: fmt::Display>(all: impl IntoIterator<Item = T>) -> String {
    let mut all = all.into_iter();
    let few: Vec<_> = all.by_ref().take(10).map(|one| one.to_string()).collect();
    match all.count() {
        0 => few.join(", "),
        more => format!("{} and {more} more", few.join(", ")),
    }
}

/// After an error of which the database says that it passes. Most of them, such as a deadlock, are over at once.
const FIRST_PAUSE: Duration = Duration::from_millis(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);
/// Once the same thing has failed for so long, somebody who watches the job hears of it.
const WORTH_A_WARNING: Duration = Duration::from_secs(1);

/// How long to wait before a function of the job is called again (R19).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Pauses {
    first: Duration,
    longest: Duration,
}

impl Pauses {
    pub const USUAL: Pauses = Pauses {
        first: Duration::from_millis(200),
        longest: Duration::from_secs(30),
    };

    pub fn new(pauses: RangeInclusive<Duration>) -> Self {
        let (first, longest) = pauses.into_inner();
        Pauses { first, longest }
    }

    /// Why they cannot be followed, if they cannot (R30).
    pub fn problem(self) -> Option<&'static str> {
        let Pauses { first, longest } = self;
        let is_wrong = first.is_zero() || first > longest || longest > Duration::from_secs(3600);
        is_wrong.then_some(
            "`pauses` go from the first one, which is not zero, to the longest one, which is an hour at most",
        )
    }

    /// The one after so many tries if the database says that the error passes.
    pub fn quick(tries: u32) -> Duration {
        let factor = 2_u32.saturating_pow(tries.saturating_sub(1));
        FIRST_PAUSE.saturating_mul(factor).min(LONGEST_PAUSE)
    }

    /// The one after so many tries otherwise, without the random part.
    pub fn after(self, tries: u32) -> Duration {
        let factor = 4_u32.saturating_pow(tries.saturating_sub(1));
        self.first.saturating_mul(factor).min(self.longest)
    }

    /// How long those between so many tries are together, each with the longest random part.
    pub fn between(self, tries: u32) -> Duration {
        let pauses = tries.saturating_sub(1);
        let (mut all, mut tries) = (Duration::ZERO, 1);
        while tries <= pauses && self.after(tries) < self.longest {
            all += self.after(tries);
            tries += 1;
        }
        let rest = self.longest.saturating_mul(pauses + 1 - tries);
        let all = all.saturating_add(rest);
        all.saturating_add(all / RANDOM_PART)
    }
}

/// A pause can get longer by this part of it.
const RANDOM_PART: u32 = 4;

/// Random numbers for the pauses, so that not all who wait for the same service come back at the same moment.
pub(crate) struct Dice(Mutex<u64>);

impl Dice {
    /// With the same seed the numbers are the same, for tests.
    pub fn new(seed: Option<u64>) -> Self {
        Dice(Mutex::new(seed.unwrap_or_else(|| random() as u64)))
    }

    /// A random part of this time.
    fn part_of(&self, time: Duration) -> Duration {
        let mut state = lock(&self.0);
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut number = *state;
        number = (number ^ (number >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        number = (number ^ (number >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        number ^= number >> 31;
        time.mul_f64(number as f64 / u64::MAX as f64)
    }
}

/// Who puts an error into words for whoever watches the job.
pub(crate) trait Speaker: Sync {
    fn say(&self, error: &Error) -> String;
}

impl<Tx: Send + 'static> Speaker for Shared<Tx> {
    fn say(&self, error: &Error) -> String {
        self.reason(error)
    }
}

/// How long something is tried again, with longer and longer pauses (R19).
pub(crate) struct Patience<'a> {
    stop: &'a Flag,
    speaker: &'a dyn Speaker,
    dice: &'a Dice,
    /// How long it goes on after the wish to stop, if that matters.
    grace: Option<Duration>,
    total: Duration,
    /// Since when the time counts.
    since: Option<Instant>,
    /// Since when the same thing fails. The time can have begun anew meanwhile, because something else got further.
    failing: Option<Instant>,
    pauses: Pauses,
    /// How often something has failed with an error of which the database says that it passes, and how often with any other one.
    quick: u32,
    failed: u32,
}

/// The time before the next try, and why there is one.
#[must_use = "nobody waits until `wait` is called and awaited"]
pub(crate) struct Pause<'a> {
    error: Error,
    time: Duration,
    /// For one that ends with the wish to stop.
    stop: Option<&'a Flag>,
}

impl<'a> Patience<'a> {
    /// The same, but the time began then, if it did.
    pub fn counted_from(self, since: Option<Instant>) -> Self {
        Patience { since, ..self }
    }

    /// The same, but it lasts for this long.
    pub fn lasting(self, total: Duration) -> Self {
        Patience { total, ..self }
    }

    /// The same with these pauses.
    pub fn with_pauses(self, pauses: Pauses) -> Self {
        Patience { pauses, ..self }
    }

    /// This time does not count, because nothing was tried in it.
    pub fn leave_out(&mut self, time: Duration) {
        if let Some(since) = &mut self.since {
            *since += time;
        }
    }

    /// The same, but not for longer than this.
    pub fn at_most(self, total: Duration) -> Self {
        Patience {
            total: total.min(self.total),
            ..self
        }
    }

    /// Waits before the next try. Fails with this error if there should be none, because the
    /// time is used up or the start was asked to stop.
    pub async fn wait(&mut self, error: impl FnOnce() -> Error) -> Result<(), Error> {
        self.next(error())?.wait(&Mutex::default()).await
    }

    /// The same without the waiting.
    pub fn next(&mut self, error: Error) -> Result<Pause<'a>, Error> {
        let since = *self.since.get_or_insert_with(Instant::now);
        let failing = self.failing.get_or_insert(since).elapsed();
        let mut left = self.total.saturating_sub(since.elapsed());
        if left.is_zero() {
            return Err(error);
        }
        if let (Some(grace), Some(asked)) = (self.grace, self.stop.since()) {
            left = left.min(grace.saturating_sub(asked.max(since).elapsed()));
        }
        if left.is_zero() {
            return Err(stopped().because(error));
        }
        let mut pause = self.coming(&error);
        if is_quick(&error) {
            self.quick = self.quick.saturating_add(1);
        } else {
            self.failed = self.failed.saturating_add(1);
            pause += self.dice.part_of(pause / RANDOM_PART);
        }
        // The last try is at the very end of the time.
        let time = pause.min(left);
        let (after_ms, pause_ms) = (failing.as_millis() as u64, time.as_millis() as u64);
        // Most of them pass at once, and nobody has to hear of those.
        let text = self.speaker.say(&error);
        if failing >= WORTH_A_WARNING {
            warn!(error = text, after_ms, pause_ms, "tries again");
        } else {
            debug!(error = text, after_ms, pause_ms, "tries again");
        }
        let stop = self.grace.filter(Duration::is_zero).map(|_| self.stop);
        Ok(Pause { error, time, stop })
    }

    /// The pause that comes after this error, without the random part.
    pub fn coming(&self, error: &Error) -> Duration {
        match is_quick(error) {
            true => Pauses::quick(self.quick + 1),
            false => self.pauses.after(self.failed + 1),
        }
    }

    /// The next pause is the one after so many tries.
    pub fn after(&mut self, tries: u32) -> &mut Self {
        let before = tries.saturating_sub(1);
        (self.quick, self.failed) = (before, before);
        self
    }

    /// It is about something that fails since then.
    pub fn of(&mut self, failing: Instant) -> &mut Self {
        self.failing = Some(failing);
        self
    }

    /// Something got further, so the time begins anew. But the pauses stay as long as they are, for what still fails.
    pub fn goes_on(&mut self) {
        self.since = None;
    }

    /// Something worked, so the time begins anew.
    pub fn reset(&mut self) {
        (self.since, self.failing) = (None, None);
        (self.quick, self.failed) = (0, 0);
    }
}

impl Pause<'_> {
    /// The longer one of both, which says why it waits.
    pub fn or_longer(self, other: Option<Self>) -> Self {
        match other {
            Some(other) if other.time > self.time => other,
            _ => self,
        }
    }

    /// Waits until the time is over. Fails if the start is asked to stop before that.
    ///
    /// `trouble` has the error meanwhile and after that, for whoever asks why nothing goes on.
    pub async fn wait(self, trouble: &Mutex<Option<Error>>) -> Result<(), Error> {
        *lock(trouble) = Some(self.error);
        if pause(self.time, self.stop).await {
            return Ok(());
        }
        let stopped = stopped();
        Err(match lock(trouble).take() {
            Some(error) => stopped.because(error),
            None => stopped,
        })
    }
}

/// This is what the database says that it passes, whoever has asked it.
fn is_quick(error: &Error) -> bool {
    error.kind() == ErrorKind::Unavailable
}

/// Sleeps. False if the start is asked to stop meanwhile.
pub(crate) async fn pause(time: Duration, stop: Option<&Flag>) -> bool {
    let asked = async {
        match stop {
            Some(stop) => stop.wait().await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = asked => false,
        () = sleep(time) => true,
    }
}

/// As long as the function of the job goes on. What it has left to tasks of its own ends with it (R11).
pub(crate) struct JobAtWork<'a, Tx: Send + 'static>(pub &'a Arc<Shared<Tx>>);

impl<Tx: Send + 'static> Drop for JobAtWork<'_, Tx> {
    fn drop(&mut self) {
        self.0.over.set();
        self.0.leave(None);
    }
}

/// Waits for an answer, but not for longer than this. If a function keeps the thread meanwhile, so that nobody can look for the answer,
/// that time does not count.
async fn waits_for<T>(long: Duration, mut call: Pin<&mut impl Future<Output = T>>) -> Option<T> {
    const PARTS: u32 = 10;
    for _ in 0..PARTS {
        if let Ok(answer) = timeout(long / PARTS, call.as_mut()).await {
            return Some(answer);
        }
    }
    None
}

/// Asks the database for a sign of life every few seconds. A function of the job can take hours in which the engine has nothing to ask but
/// the heartbeat, and that only comes every third of a lease. So nobody else would hear soon that the database is away (R32).
pub(crate) async fn asks<Tx: Send + 'static>(shared: Weak<Shared<Tx>>) {
    let mut answered = Instant::now();
    loop {
        sleep(ASKS_AFTER).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        let asked = Instant::now();
        let answers = async {
            // If there is no server any more, this fails at once.
            let limit = LONG_FOR_A_CALL * 2;
            while !matches!(
                timeout(limit, shared.store.sign_of_life()).await,
                Ok(Ok(()))
            ) {
                sleep(Duration::from_secs(1)).await;
            }
        };
        let mut answers = pin!(answers);
        if waits_for(LONG_FOR_A_CALL, answers.as_mut()).await.is_none() {
            // A call that waits for its answer meanwhile has said the same.
            if lock(&shared.silent).is_none_or(|said| said < answered) {
                shared.says_it_is_slow("ask for a sign of life", asked);
            }
            answers.await;
            let after_ms = millis(asked.elapsed());
            info!(after_ms, "the database answers again");
        }
        answered = Instant::now();
    }
}

/// Renews the leases of a start for as long as it lives (R11).
pub(crate) async fn beat<Tx: Send + 'static>(shared: Weak<Shared<Tx>>, lease: Duration) {
    let (mut pause, mut renewed) = (lease / 3, Instant::now());
    let mut has_failed = false;
    loop {
        sleep(pause).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        let renews = shared.renew(None);
        // Whoever has heard that it does not work need not hear it of every try.
        let renewed_now = match has_failed {
            true => renews.await,
            false => {
                shared
                    .says_if_slow("renew the leases", lease / 3, renews)
                    .await
            }
        };
        pause = match renewed_now {
            Ok(()) => {
                if std::mem::take(&mut has_failed) {
                    info!("the leases are renewed again");
                }
                renewed = Instant::now();
                // In a task of its own, so that the next heartbeat does not wait for it.
                if shared.noting.try_lock().is_ok() {
                    let notes = Arc::clone(&shared);
                    tokio::spawn(async move { notes.note(lease / 3).await }.in_current_span());
                }
                lease / 3
            }
            Err(e) => {
                if !std::mem::replace(&mut has_failed, true) {
                    let (after_ms, error) = (millis(renewed.elapsed()), shared.reason(&*e));
                    warn!(after_ms, error, "the leases cannot be renewed");
                }
                lease / 10
            }
        };
    }
}

impl<Tx: Send + 'static> Shared<Tx> {
    /// The steps of the run with all that was ever saved for them.
    pub async fn steps_of_the_run(&self) -> Result<Vec<StepInfo>, Error> {
        let read = || -> Fut<'_, _> { Box::pin(async { Ok(self.store.steps(self.run).await?) }) };
        self.call("read the steps of the run", read).await
    }

    /// Whether this start works on a part of the step right now.
    pub fn works_on(&self, step: &str) -> bool {
        let owned = lock(&self.owned);
        let mut parts = owned.values();
        parts.any(|part| &*part.step == step && !part.lost.is_set())
    }

    /// Renews the leases of all parts, or of one.
    ///
    /// Not of a part whose time is up. A function that does not let go of its thread cannot be cut
    /// off, but another process can have the part then, and another function the room (R15).
    pub async fn renew(&self, only: Option<i64>) -> Result<()> {
        let is_wanted = |owner: i64, part: &Ownership| match only {
            Some(only) => only == owner,
            None if !part.still.is_over() => true,
            None => {
                // Its function would have been cut off by now, but it keeps its thread, or the job has put it aside.
                part.leave_room();
                false
            }
        };
        let owned: Vec<_> = lock(&self.owned)
            .iter()
            .filter(|(owner, part)| is_wanted(**owner, part))
            .map(|(owner, part)| (*owner, Arc::clone(part)))
            .collect();
        let owners: Vec<_> = owned
            .iter()
            .map(|(owner, part)| (*owner, part.lease))
            .collect();
        // Less than a lease, so that there is time for another try.
        let since = Instant::now();
        let (lease, limit) = (self.settings.lease, self.settings.lease / 3);
        let answer = timeout(limit, self.store.beat(self.start, lease, &owners)).await;
        let beat = answer.unwrap_or_else(|_| Err(NoAnswer(limit).into()))?;
        *lock(&self.away) = None;
        for (owner, part) in &owned {
            if beat.lost.contains(owner) {
                part.lost.set();
            }
            *lock(&part.renewed) = Some(since);
        }
        if beat.stop && !self.stop.is_set() {
            info!("somebody has asked this start to stop");
            self.stop.set();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A function can also use the database that does not keep the history.
    #[cfg(all(feature = "mongodb", feature = "postgres"))]
    #[test]
    fn r19_the_errors_of_both_databases_are_known() {
        let lost = || std::io::Error::other("the server is gone");
        let one = ::mongodb::error::Error::from(lost());
        let other = sqlx::Error::PoolTimedOut;
        assert!(!got_no_answer(&one) && !got_no_answer(&other));
        assert!(crate::is_passing_elsewhere(&one));
        assert!(crate::is_passing_elsewhere(&other));
        assert!(!crate::is_passing_elsewhere(&sqlx::Error::RowNotFound));
        assert!(!crate::is_passing_elsewhere(&lost()));
    }

    /// The process can stand still between a save and the moment at which this start comes to note it. That is time without a save. The
    /// time in which the clock itself stands still is none.
    #[tokio::test(start_paused = true)]
    async fn r15_the_time_of_a_part_begins_with_its_last_save() {
        let pass = async |tenths: u64| {
            tokio::time::advance(Duration::from_millis(100 * tenths)).await;
        };
        for stands_still in [false, true] {
            let clock = Clock::new(Duration::from_secs(5));
            pass(20).await;
            clock.reset(clock.now());
            pass(10).await;
            let saved = clock.now();
            pass(10).await;
            if stands_still {
                clock.stop();
                pass(1000).await;
                clock.go_on();
            }
            pass(20).await;
            clock.reset(saved);
            pass(19).await;
            assert!(!clock.is_over(), "after 4.9 seconds");
            pass(2).await;
            assert!(clock.is_over(), "after 5.1 seconds");
            clock.reset(clock.now());
            assert!(clock.is_over(), "it was too late");
        }
    }

    #[test]
    fn what_a_store_says_about_a_transaction_that_is_gone_keeps_its_cause() {
        let why = Error::new(ErrorKind::Database, "it is gone").because("there is another server");
        let gone = Gone(why.into());
        assert_eq!(
            chain(&gone, |_| None),
            "it is gone: there is another server"
        );
    }
}
