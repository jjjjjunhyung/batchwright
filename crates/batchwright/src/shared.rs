//! What everything in one start has in common: the database, the leases, the names of the
//! steps, and the wish to stop.

use crate::error::{BoxError, Error, ErrorKind, Passing, Result, causes, chain, has};
use crate::steps::Steps;
use crate::store::{Cause, Fut, StepId, Store, Take};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::error::Error as _;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, sleep, timeout};

/// A part, by the name of its step and its number.
pub(crate) type Which = (Arc<str>, i32);

/// The times a job can set.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    /// How long an owner counts as alive without being heard of (R11), and how long one
    /// call to the database may take (R15).
    pub lease: Duration,
    /// How long a passing error is tried again (R19).
    pub patience: Duration,
    /// How long a part may go without saving anything (R15).
    pub time_limit: Duration,
}

pub(crate) struct Shared<Tx: Send + 'static> {
    pub store: Arc<dyn Store<Tx = Tx>>,
    pub run: i64,
    pub start: i64,
    pub settings: Settings,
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
    /// The first thing the program asked for that cannot be done.
    misused: Mutex<Option<String>>,
    pub steps: Arc<Steps>,
    /// The parts this start owns, by owner number.
    pub owned: Mutex<HashMap<i64, Arc<Ownership>>>,
    /// Set when the function of the job is over.
    pub over: Flag,
    /// How many parts are being worked on right now.
    busy: watch::Sender<usize>,
}

/// What the heartbeat knows about a part.
pub(crate) struct Ownership {
    pub lease: Duration,
    /// The owner numbers of the parts around it.
    pub around: Vec<i64>,
    pub lost: Flag,
    /// When something was saved last.
    pub moved: Mutex<Instant>,
    /// When the last call that renewed the lease began.
    pub renewed: Mutex<Option<Instant>>,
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

/// The beginning of a text that is about to be stored. No database stores the character 0.
pub(crate) fn short(text: &str) -> String {
    let start = text.chars().take(4_000);
    start
        .map(|c| if c == '\0' { '\u{fffd}' } else { c })
        .collect()
}

impl<Tx: Send + 'static> Shared<Tx> {
    pub fn new(store: Arc<dyn Store<Tx = Tx>>, settings: Settings) -> Self {
        Shared {
            store,
            run: 0,
            start: random(),
            settings,
            stop: Arc::default(),
            obeyed: Mutex::default(),
            told: AtomicBool::new(false),
            failures: Mutex::default(),
            cut_off: Mutex::default(),
            never_again: Mutex::default(),
            active: Mutex::default(),
            away: Mutex::default(),
            misused: Mutex::default(),
            steps: Arc::default(),
            owned: Mutex::default(),
            over: Flag::default(),
            busy: watch::Sender::new(0),
        }
    }

    pub fn cause(&self, error: &BoxError) -> Cause {
        // What the program does wrong does not pass, also if such an error has a passing one in it or is marked as one.
        let mut own = causes(&**error).filter_map(|e| e.downcast_ref::<Error>());
        if own.any(|e| e.kind() == ErrorKind::Misuse) {
            return Cause::Other;
        }
        if has::<Passing>(&**error) {
            return Cause::Passing;
        }
        match self.cause_in_database(error) {
            Cause::Other if is_lost_connection(&**error) => Cause::Passing,
            cause => cause,
        }
    }

    /// The same, but only if the error is one of the database.
    fn cause_in_database(&self, error: &BoxError) -> Cause {
        if error.is::<NoAnswer>() || error.is::<Gone>() {
            Cause::Passing
        } else {
            self.store.cause(&**error)
        }
    }

    /// An error and its causes in one line, in the words of the store.
    pub fn text(&self, error: &(dyn std::error::Error + 'static)) -> String {
        chain(error, |error| self.store.words(error))
    }

    /// The same, short enough to be stored.
    pub fn reason(&self, error: &(dyn std::error::Error + 'static)) -> String {
        short(&self.text(error))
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

    pub fn patience(&self) -> Patience<'_> {
        Patience {
            stop: &self.stop,
            grace: Some(Duration::ZERO),
            total: self.settings.patience,
            since: None,
            pause: FIRST_PAUSE,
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
            grace: Some(self.settings.lease / 2),
            ..self.patience()
        }
    }

    /// One call to the database, with a time limit (R15).
    pub async fn limited<T>(&self, call: impl Future<Output = Result<T>>) -> Result<T> {
        self.limited_to(self.settings.lease, call).await
    }

    pub async fn limited_to<T>(
        &self,
        limit: Duration,
        call: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let answer = timeout(limit, call)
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
        let patience = self.patience().counted_from(self.away());
        self.insist(patience, what, call).await
    }

    pub async fn insist<'a, T>(
        &self,
        mut patience: Patience<'_>,
        what: &str,
        call: impl Fn() -> Fut<'a, Result<T>>,
    ) -> Result<T, Error> {
        loop {
            match self.limited(call()).await {
                Ok(answer) => return Ok(answer),
                Err(e) if self.cause(&e) == Cause::Passing => {
                    patience.wait(|| refused(what, e)).await?;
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
        tokio::spawn(async move {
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
        });
        let answer = answer.await.ok();
        let taken = answer.and_then(|mut answer| answer.taken.take());
        taken.unwrap_or_else(|| {
            let what = "the runtime ended while a part was taken";
            Err(Error::new(ErrorKind::Database, what))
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
            let stays = around.is_some_and(|around| !part.around.contains(&around));
            if !stays {
                part.lost.set();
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
            let left = (self.settings.lease / 2).saturating_sub(since.elapsed());
            let mut busy = self.busy.subscribe();
            let _ = timeout(left, busy.wait_for(|n| *n == 0)).await;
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
    /// Calls a function of the job again and again for as long as its error is a passing one (R19).
    pub async fn persist<T>(
        &self,
        what: impl Fn() -> String,
        mut work: impl AsyncFnMut() -> Result<T>,
    ) -> Result<T, Error> {
        let mut patience = self.patience();
        loop {
            match work().await {
                Ok(value) => return Ok(value),
                Err(e) if self.cause(&e) == Cause::Passing => {
                    patience.wait(|| self.stayed(what(), e)).await?;
                }
                Err(e) => return Err(Error::from_work(what, e)),
            }
        }
    }

    /// For a passing error that did not pass in all the time there was.
    pub fn stayed(&self, what: String, error: BoxError) -> Error {
        let kind = match self.cause_in_database(&error) {
            Cause::Passing => ErrorKind::Database,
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
    match error.downcast::<Error>() {
        Ok(own) => *own,
        Err(other) => Error::new(ErrorKind::Database, format!("cannot {what}")).because(other),
    }
}

/// Whether a connection was refused or lost, no matter to what.
fn is_lost_connection(error: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind::*;
    let lost = [
        ConnectionRefused,
        ConnectionReset,
        ConnectionAborted,
        NotConnected,
        BrokenPipe,
        TimedOut,
        UnexpectedEof,
    ];
    causes(error)
        .filter_map(|e| e.downcast_ref::<std::io::Error>())
        .any(|e| lost.contains(&e.kind()))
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

const FIRST_PAUSE: Duration = Duration::from_millis(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// How long something is tried again, with longer and longer pauses (R19).
pub(crate) struct Patience<'a> {
    stop: &'a Flag,
    /// How long it goes on after the wish to stop, if that matters.
    grace: Option<Duration>,
    total: Duration,
    since: Option<Instant>,
    pause: Duration,
}

impl Patience<'_> {
    /// The same, but the time began then, if it did.
    pub fn counted_from(self, since: Option<Instant>) -> Self {
        Patience { since, ..self }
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
        let since = *self.since.get_or_insert_with(Instant::now);
        let mut left = self.total.saturating_sub(since.elapsed());
        if left.is_zero() {
            return Err(error());
        }
        if let (Some(grace), Some(asked)) = (self.grace, self.stop.since()) {
            left = left.min(grace.saturating_sub(asked.max(since).elapsed()));
        }
        // The last try is at the very end of the time.
        let stop = self.grace.filter(Duration::is_zero).map(|_| self.stop);
        if left.is_zero() || !pause(self.pause.min(left), stop).await {
            return Err(stopped().because(error()));
        }
        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
        Ok(())
    }

    /// Something worked, so the time begins anew.
    pub fn reset(&mut self) {
        (self.since, self.pause) = (None, FIRST_PAUSE);
    }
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

/// Renews the leases of a start for as long as it lives (R11).
pub(crate) async fn beat<Tx: Send + 'static>(shared: Weak<Shared<Tx>>, lease: Duration) {
    let mut pause = lease / 3;
    loop {
        sleep(pause).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        pause = if shared.renew(None).await.is_ok() {
            lease / 3
        } else {
            lease / 10
        };
    }
}

impl<Tx: Send + 'static> Shared<Tx> {
    /// Renews the leases of all parts, or of one.
    ///
    /// Not of a part whose time is up. A function that does not let go of its thread cannot be cut
    /// off, but another process can have the part then (R15).
    pub async fn renew(&self, only: Option<i64>) -> Result<()> {
        let limit = self.settings.time_limit;
        let owned: Vec<_> = lock(&self.owned)
            .iter()
            .filter(|(owner, part)| match only {
                Some(only) => only == **owner,
                None => lock(&part.moved).elapsed() < limit,
            })
            .map(|(owner, part)| (*owner, Arc::clone(part)))
            .collect();
        let owners: Vec<_> = owned
            .iter()
            .map(|(owner, part)| (*owner, part.lease))
            .collect();
        // Less than a lease, so that there is time for another try.
        let since = Instant::now();
        let answer = timeout(
            self.settings.lease / 3,
            self.store.beat(self.start, &owners),
        )
        .await;
        let lost = answer.unwrap_or_else(|_| Err(NoAnswer(self.settings.lease / 3).into()))?;
        *lock(&self.away) = None;
        for (owner, part) in &owned {
            if lost.contains(owner) {
                part.lost.set();
            }
            *lock(&part.renewed) = Some(since);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
