//! How far a start has come, and where its time goes.

use crate::shared::lock;
use crate::store::Counts;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// Where the time of some work went, and how often something was done for it.
///
/// Parts that are worked on at the same time count one by one. So together they can have taken longer than the start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Times {
    /// In the source, which was asked for records.
    pub read: Duration,
    /// In the functions that work on items, such as the one of [`map`](crate::Reading::map).
    pub work: Duration,
    /// In the functions that write or send items, and in those of [`tx`](crate::Step::tx) and [`run`](crate::Step::run).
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
/// The numbers are what is new since the last time. So whoever adds them up has all that the start has done.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Progress {
    /// The name of the job.
    pub job: String,
    /// The key of the run. There are as many of them as there are runs, so it makes a bad label for a metric.
    pub key: String,
    /// The number of the run.
    pub run: i64,
    /// The full name of the step that this is about. A step inside of a part is called `files[3] > load`. Nothing at the end of the
    /// start.
    pub step: Option<String>,
    /// The part for which something was saved, counting from 0. Nothing at the end of a step or of the start.
    pub part: Option<i32>,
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
#[cfg_attr(not(test), expect(dead_code, reason = "nobody measures a save yet"))]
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

#[cfg_attr(not(test), expect(dead_code, reason = "nobody tells anything yet"))]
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

    /// Measures until the result is dropped, so what is cut off counts as well. Two of them at once would count the same time twice.
    pub fn measure(&self, phase: Phase) -> Measure<'_> {
        Measure {
            tally: self,
            phase,
            since: Instant::now(),
        }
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
    fn and(mut self, more: Numbers) -> Self {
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
