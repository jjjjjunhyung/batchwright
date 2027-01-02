//! How far a start has come, and where its time goes.

use crate::error::{Error, ErrorKind, Panicked};
use crate::log::{info, warn};
use crate::shared::{NoAnswer, Shared, lock, millis};
use crate::steps::{AtWork, Ended};
use crate::store::{Cause, Counts};
use futures_util::TryFutureExt;
use std::collections::HashMap;
use std::error::Error as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout};

/// Where the time of some work went, and how often something was done for it.
///
/// Parts that are worked on at the same time count one by one. So together they can have taken longer than the start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Times {
    /// In the source, which was asked for records.
    pub read: Duration,
    /// In the functions that work on items, such as the one of [`map`](crate::Reading::map), and in the one that finds out what the
    /// [`parts`](crate::Step::parts) of a step are.
    pub work: Duration,
    /// In the functions that write or send items, in the file of [`write_to`](crate::Reading::write_to), and in the functions of
    /// [`tx`](crate::Step::tx), [`run`](crate::Step::run) and [`each_start`](crate::Cx::each_start).
    pub write: Duration,
    /// In the calls with which the engine saves how far the work has come.
    pub save: Duration,
    /// Until something else was over: another process, a function that has the connection, a pause before the next try.
    pub wait: Duration,
    /// How many chunks were saved.
    pub chunks: u64,
    /// How often something was tried again, because it can work the next time (R19).
    pub tries: u64,
}

impl std::ops::AddAssign for Times {
    fn add_assign(&mut self, other: Times) {
        self.read += other.read;
        self.work += other.work;
        self.write += other.write;
        self.save += other.save;
        self.wait += other.wait;
        self.chunks += other.chunks;
        self.tries += other.tries;
    }
}

/// How far a start has come, for somebody who watches it.
///
/// The numbers are what is new since the last time. So whoever adds them up has all that the start has done. A test of a function for
/// [`watch`](crate::Job::watch) can begin with an empty one (`Progress::default()`).
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct Progress {
    /// The name of the job.
    pub job: String,
    /// The key of the run. There are as many of them as there are runs, so it makes a bad label for a metric.
    pub key: String,
    /// The number of the run.
    pub run: i64,
    /// The number of the start, as it is in the log.
    pub start: i64,
    /// The full name of the step that this is about. A step inside of a part is called `files[3] > load`. Nothing at the end of the
    /// start.
    pub step: Option<String>,
    /// The part for which something was saved, counting from 0. Nothing at the end of a step or of the start.
    pub part: Option<usize>,
    /// How the step has ended, or the start if there is no step: `completed`, `stopped` or `failed`. Nothing as long as it goes on.
    pub ending: Option<&'static str>,
    /// What was saved.
    pub counts: Counts,
    /// What this has taken.
    pub times: Times,
    /// How long the start has been in the step, or at work if there is no step.
    pub elapsed: Duration,
}

/// What a start has done for a step, or for a part of one. Whoever does something for it adds to its numbers. They count for everything
/// around it as well: for the step of a part, and for the part that a step is inside of.
#[derive(Debug, Default)]
pub(crate) struct Tally {
    around: Option<Arc<Tally>>,
    sums: Mutex<Sums>,
}

#[derive(Debug, Default)]
struct Sums {
    all: Numbers,
    /// What nobody was told yet, here or further in.
    new: Numbers,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct Numbers {
    /// How often a part was taken.
    pub parts: u64,
    /// What was saved. The last save of a part with steps of its own has the sum of what these have saved, which is in here already.
    pub counts: Counts,
    pub times: Times,
}

/// What a time is spent on.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Phase {
    Read,
    Work,
    Write,
    Save,
    Wait,
}

impl Tally {
    /// For a part of a step, or for a step inside of a part.
    pub fn inside(around: Option<&Arc<Tally>>) -> Arc<Self> {
        Arc::new(Tally {
            around: around.cloned(),
            sums: Mutex::default(),
        })
    }
}

impl Tally {
    /// Adds this here and to everything around it. That comes first, so that it never has less than what is inside of it.
    pub fn add(&self, more: Numbers) {
        if let Some(around) = &self.around {
            around.add(more);
        }
        let mut sums = lock(&self.sums);
        sums.all = sums.all.and(more);
        sums.new = sums.new.and(more);
    }

    /// One more part of this step was taken. For what is around the step that is no part.
    pub fn takes_a_part(&self) {
        lock(&self.sums).all.parts += 1;
    }

    /// Measures until the result is dropped, so what is cut off counts as well. Two of them at once would count the same time twice.
    pub fn measure(&self, phase: Phase) -> Measure<'_> {
        Measure {
            tally: self,
            phase,
            since: Instant::now(),
        }
    }

    /// Waits for the next try, and counts that as well if there is one.
    pub fn pause<T, E>(
        &self,
        wait: impl Future<Output = Result<T, E>>,
    ) -> impl Future<Output = Result<T, E>> {
        let waits = self.measure(Phase::Wait);
        wait.inspect_ok(move |_| {
            drop(waits);
            let mut more = Numbers::default();
            more.times.tries = 1;
            self.add(more);
        })
    }

    /// All that this start has done.
    pub fn all(&self) -> Numbers {
        lock(&self.sums).all
    }

    /// What nobody was told yet. It is not new any more then, and not for those around it either. So what is told at the end of a step
    /// is only what was not told with its parts.
    pub fn take_new(&self) -> Numbers {
        let new = std::mem::take(&mut lock(&self.sums).new);
        for tally in std::iter::successors(self.around.as_deref(), |tally| tally.around.as_deref())
        {
            let mut sums = lock(&tally.sums);
            sums.new = sums.new.without(new);
        }
        new
    }
}

impl Numbers {
    pub fn and(mut self, more: Numbers) -> Self {
        self.parts += more.parts;
        self.counts += more.counts;
        self.times += more.times;
        self
    }

    fn without(self, told: Numbers) -> Self {
        let (counts, times) = (self.counts, self.times);
        Numbers {
            parts: self.parts.saturating_sub(told.parts),
            counts: Counts {
                read: counts.read.saturating_sub(told.counts.read),
                written: counts.written.saturating_sub(told.counts.written),
                rejected: counts.rejected.saturating_sub(told.counts.rejected),
                in_doubt: counts.in_doubt.saturating_sub(told.counts.in_doubt),
            },
            times: Times {
                read: times.read.saturating_sub(told.times.read),
                work: times.work.saturating_sub(told.times.work),
                write: times.write.saturating_sub(told.times.write),
                save: times.save.saturating_sub(told.times.save),
                wait: times.wait.saturating_sub(told.times.wait),
                chunks: times.chunks.saturating_sub(told.times.chunks),
                tries: times.tries.saturating_sub(told.times.tries),
            },
        }
    }
}

/// Made by [`Tally::measure`].
#[must_use = "it measures until it is dropped"]
pub(crate) struct Measure<'a> {
    tally: &'a Tally,
    phase: Phase,
    since: Instant,
}

impl Drop for Measure<'_> {
    fn drop(&mut self) {
        let (mut more, time) = (Numbers::default(), self.since.elapsed());
        let times = &mut more.times;
        match self.phase {
            Phase::Read => times.read = time,
            Phase::Work => times.work = time,
            Phase::Write => times.write = time,
            Phase::Save => times.save = time,
            Phase::Wait => times.wait = time,
        }
        self.tally.add(more);
    }
}

/// How often a start says how far it has come.
pub(crate) const EVERY: Duration = Duration::from_secs(30);
/// It says so if nothing was saved for a part in this fraction of its time.
pub(crate) const QUIET: u32 = 6;

/// Tells whoever watches the job how far it has come, and where nothing is saved, for as long as the start lives (R32). In a task of its
/// own, so that one also hears of a function that does not let go of its thread, if the program has more than one.
pub(crate) async fn tells<Tx: Send + 'static>(shared: Weak<Shared<Tx>>) {
    let mut next = Instant::now() + EVERY;
    // How much was read of each step until the line before, and when that was.
    let mut before: HashMap<String, (u64, Instant)> = HashMap::new();
    loop {
        let Some(its) = shared.upgrade() else {
            return;
        };
        let look = Instant::now() + its.tells_what_is_quiet();
        let is_short = Arc::clone(&its.is_short);
        drop(its);
        tokio::select! {
            () = sleep_until(look.min(next)) => {}
            () = is_short.notified() => {}
        }
        if Instant::now() >= next {
            next = Instant::now() + EVERY;
            if let Some(its) = shared.upgrade() {
                its.tells_how_far(&mut before);
            }
        }
    }
}

/// A function that wants to hear how far a start has come.
pub(crate) type Watch = Arc<dyn Fn(&Progress) + Send + Sync>;

/// How a start is done with a step, or with the whole job, and why if it was not completed.
pub(crate) fn ending_of<Tx: Send + 'static>(shared: &Shared<Tx>, error: Option<&Error>) -> Ended {
    let Some(error) = error else {
        return ("completed", None);
    };
    match error.kind() {
        // With a reason only if something went wrong as well.
        ErrorKind::Stopped => ("stopped", error.source().map(|_| shared.reason(error))),
        _ => ("failed", Some(shared.reason(error))),
    }
}

impl<Tx: Send + 'static> Shared<Tx> {
    /// Tells the function that watches the job what is new (R38). Without a step it is about the whole start.
    pub fn tell(
        &self,
        step: Option<&str>,
        part: Option<i32>,
        ending: Option<&'static str>,
        new: impl FnOnce() -> Numbers,
    ) {
        let Some(watch) = &self.watch else {
            return;
        };
        if self.is_unwatched.load(Relaxed) {
            return;
        }
        let Numbers { counts, times, .. } = new();
        let progress = Progress {
            job: self.job.clone(),
            key: self.key.clone(),
            run: self.run,
            start: self.start,
            step: step.map(Into::into),
            part: part.and_then(|part| part.try_into().ok()),
            ending,
            counts,
            times,
            elapsed: match step {
                Some(step) => self.steps.elapsed(step),
                None => self.began.elapsed(),
            },
        };
        let told = catch_unwind(AssertUnwindSafe(|| watch(&progress)));
        if let Err(panic) = told {
            self.is_unwatched.store(true, Relaxed);
            let error = self.stored(&Panicked::new(&*panic, 0).to_string());
            warn!(error, "the job is not watched any more");
        }
    }

    /// Writes down what the start has done for its steps so far (R38). Nothing depends on that, so an error ends nothing. Returns whether it
    /// makes no sense to do it once more.
    pub async fn note(&self, limit: Duration) -> bool {
        if self.is_forgotten.load(Relaxed) {
            return true;
        }
        let mut work = vec![];
        let noted = async {
            // One after the other, or an older one could come last.
            let _one = self.noting.lock().await;
            work = self.steps.work();
            match work.is_empty() {
                true => Ok(()),
                false => self.store.note(self.run, self.start, &work).await,
            }
        };
        let noted = timeout(limit, noted).await;
        let Err(error) = noted.unwrap_or_else(|_| Err(NoAnswer(limit).into())) else {
            return true;
        };
        self.steps.not_noted(&work);
        if self.cause(&error) != Cause::Passing {
            self.is_forgotten.store(true, Relaxed);
        }
        if !self.has_told_of_history.swap(true, Relaxed) {
            let error = self.reason(&*error);
            warn!(error, "the history cannot be written");
        }
        self.is_forgotten.load(Relaxed)
    }

    fn tells_how_far(&self, before: &mut HashMap<String, (u64, Instant)>) {
        let now = Instant::now();
        for at_work in self.steps.at_work() {
            let AtWork {
                step,
                tally,
                began,
                is_called,
            } = at_work;
            // Otherwise it waits for another process, and has said that.
            if !is_called && !self.works_on(&step) {
                continue;
            }
            let Counts {
                read,
                written,
                rejected,
                ..
            } = tally.all().counts;
            let (had, since) = before.get(&step).copied().unwrap_or((0, began));
            let time = now.saturating_duration_since(since).as_secs_f64();
            let per_second = (read.saturating_sub(had) as f64 / time.max(0.001)).round() as u64;
            let elapsed_ms = millis(now.saturating_duration_since(began));
            info!(
                step,
                read, written, rejected, per_second, elapsed_ms, "at work"
            );
            before.insert(step, (read, now));
        }
    }

    /// Says so once after each save. Returns when it has to look again.
    fn tells_what_is_quiet(&self) -> Duration {
        let owned: Vec<_> = lock(&self.owned).values().map(Arc::clone).collect();
        let mut next = EVERY;
        for part in &owned {
            let (limit, (since, elapsed)) = (part.still.limit, part.still.since());
            let long = limit / QUIET;
            if elapsed < long {
                next = next.min(long - elapsed);
                continue;
            }
            next = next.min(long);
            // Whatever is inside of it says more.
            let is_around = owned.iter().flat_map(|inner| &inner.around);
            let is_around = is_around.map(Arc::as_ptr).any(|it| it == Arc::as_ptr(part));
            if is_around || lock(&part.told).replace(since) == Some(since) {
                continue;
            }
            warn!(
                step = &*part.step,
                part = part.part,
                after_ms = millis(elapsed),
                stall_limit_ms = millis(limit),
                "nothing was saved for a while"
            );
        }
        // A limit can be so short that this would never end.
        next.max(Duration::from_millis(100))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{sleep, timeout};

    const SECOND: Duration = Duration::from_secs(1);

    /// A step with two parts, and the first one has a step of its own.
    #[tokio::test(start_paused = true)]
    async fn what_is_done_inside_counts_for_everything_around_it() {
        let step = Tally::inside(None);
        let [first, second] = [(); 2].map(|()| Tally::inside(Some(&step)));
        let inner = Tally::inside(Some(&first));
        let part = Tally::inside(Some(&inner));
        let reads = async {
            let _reads = part.measure(Phase::Read);
            sleep(5 * SECOND).await;
        };
        timeout(2 * SECOND, reads).await.expect_err("it is cut off");
        let waits = second.measure(Phase::Wait);
        sleep(SECOND).await;
        drop(waits);
        let mut saved = Numbers::default();
        (saved.counts.read, saved.times.chunks) = (7, 1);
        part.add(saved);

        let numbers = |tally: &Tally| {
            let Numbers { counts, times, .. } = tally.all();
            (counts.read, times.chunks, times.read, times.wait)
        };
        for tally in [&part, &inner, &first] {
            assert_eq!(numbers(tally), (7, 1, 2 * SECOND, Duration::ZERO));
        }
        assert_eq!(numbers(&second), (0, 0, Duration::ZERO, SECOND));
        assert_eq!(numbers(&step), (7, 1, 2 * SECOND, SECOND));
    }

    /// Whoever adds up what was told of the parts and of the step gets what the step has.
    #[test]
    fn everything_is_told_once() {
        let step = Tally::inside(None);
        let parts = [(); 2].map(|()| Tally::inside(Some(&step)));
        let of = |written: u64, tries: u64| {
            let mut numbers = Numbers::default();
            (numbers.counts.written, numbers.times.tries) = (written, tries);
            numbers
        };
        let mut told = vec![];
        for (n, part) in parts.iter().enumerate() {
            for _ in 0..2 {
                part.add(of(10, n as u64));
                told.push(part.take_new());
            }
            assert_eq!(part.take_new(), Numbers::default());
            assert_eq!(part.all(), of(20, 2 * n as u64));
        }
        parts[1].add(of(0, 1));
        step.add(of(0, 5));
        told.push(step.take_new());
        assert_eq!(told, [of(10, 0), of(10, 0), of(10, 1), of(10, 1), of(0, 6)]);
        assert_eq!(step.take_new(), Numbers::default());
        assert_eq!(step.all(), of(40, 8));
    }
}
