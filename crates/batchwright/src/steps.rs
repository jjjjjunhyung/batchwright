//! The steps a start has come to (R7).

use crate::progress::{Numbers, Tally, Times};
use crate::shared::lock;
use crate::step::INSIDE;
use crate::store::{Counts, Done, StepInfo, Work};
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// What a start knows about a step.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StepReport {
    /// The full name. A step inside of a part is called `files[3] > load`.
    pub name: String,
    /// Whether this start has seen the step done. If the run is completed and this start has not, then
    /// another process has finished it.
    pub done: bool,
    /// Whether the step was done already when this start came to it. Then others have done everything that is in `counts`, and this start
    /// nothing.
    pub already_done: bool,
    /// The counts of all starts and processes if the step is done, else what this start saved.
    pub counts: Counts,
    /// How long this start was in the step, also while another process worked on it. Nothing for a step that another
    /// start has done before.
    pub elapsed: Duration,
    /// Where the time of this start went, with that of all that is inside of the step. Its parts are added up, so this can be longer than
    /// `elapsed`.
    pub times: Times,
    /// Why the step has failed, if the job has gone on without it, see [`Cx::go_on_without`](crate::Cx::go_on_without).
    pub failure: Option<String>,
}

impl StepReport {
    fn new(name: String) -> Self {
        StepReport {
            name,
            done: false,
            already_done: false,
            counts: Counts::default(),
            elapsed: Duration::ZERO,
            times: Times::default(),
            failure: None,
        }
    }

    /// A step of a run that was completed before.
    pub(crate) fn of_the_past(step: StepInfo) -> Self {
        StepReport {
            done: true,
            already_done: true,
            counts: step.counts,
            failure: step.failure,
            ..StepReport::new(step.step)
        }
    }

    /// What the database has about a step that is done, with all that earlier starts have saved for it.
    fn is_done(&mut self, done: &Done) {
        (self.done, self.counts) = (true, done.counts);
        self.failure.clone_from(&done.failure);
    }
}

#[derive(Default)]
pub(crate) struct Steps(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// In the order the program came to them.
    all: Vec<Known>,
    /// How often the program has come to a step.
    entered: usize,
    index: HashMap<Arc<str>, usize>,
    /// Those that go on under an old name, and which one that is.
    renamed: HashMap<Arc<str>, Arc<str>>,
    /// Those beside each other, by what their names begin with. There can be thousands of parts with
    /// steps of their own, and nobody looks through all of them for the ones in one part.
    beside: HashMap<String, Vec<usize>>,
}

/// A step that the program has come to.
struct Known {
    kind: Kind,
    report: StepReport,
    state: State,
    tally: Arc<Tally>,
    /// When the program has come to it the first time, and when it did last.
    began: Instant,
    since: Instant,
    /// When the program has left it. Nothing as long as it is in it.
    ended: Option<Instant>,
    /// What had become of it then.
    ending: Option<Ended>,
    /// Whether this start has done anything for it.
    has_begun: bool,
    /// Whether a function of the job works for it that has no part: the one that splits it, or one of `each_start`.
    is_called: bool,
    /// Whether the history has its end (R38).
    is_noted: bool,
}

/// What has such a name.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Kind {
    Step,
    /// What each start does (R36). Nobody else has to hear of it, so it is not among the steps of the run.
    EachStart,
}

/// How a start was done with a step: `completed`, `stopped` or `failed`, and why if it was not completed.
pub(crate) type Ended = (&'static str, Option<String>);

impl Known {
    fn is_step(&self) -> bool {
        self.kind == Kind::Step
    }

    /// Whether there is anything to say about what this start has done for it. Not for a step that was done before.
    fn is_worth_a_word(&self) -> bool {
        self.has_begun || self.ending.is_some() || self.tally.all() != Numbers::default()
    }
}

impl Inner {
    /// Those whose names begin with this, but not those further in.
    fn directly(&self, within: &str) -> impl Iterator<Item = &Known> {
        let at = self.beside.get(within).map_or(&[][..], Vec::as_slice);
        at.iter().map(|at| &self.all[*at])
    }

    fn get(&self, name: &str) -> Option<&Known> {
        self.index.get(name).map(|at| &self.all[*at])
    }

    fn get_mut(&mut self, name: &str) -> Option<&mut Known> {
        self.index.get(name).map(|at| &mut self.all[*at])
    }
}

#[derive(Clone, Copy, PartialEq)]
enum State {
    /// The program is in it. The number tells it from an earlier one with the same name.
    Running(usize),
    Done,
    /// It can be tried again: it ended with an error, was dropped, or the part around it is worked
    /// on once more.
    Free,
}

impl Steps {
    /// Notes that the program has come to this step, whose name begins with `within`. `None` if it is in
    /// it already, or was. What is done for it counts for the part `around` it as well.
    pub fn enter(
        self: &Arc<Self>,
        kind: Kind,
        within: &str,
        name: &Arc<str>,
        around: Option<&Arc<Tally>>,
    ) -> Option<Entered> {
        let steps = &mut *lock(&self.0);
        let name = &Arc::clone(steps.renamed.get(name).unwrap_or(name));
        steps.entered += 1;
        let running = State::Running(steps.entered);
        let tally = match steps.get_mut(name) {
            Some(step) if step.state != State::Free || step.kind != kind => return None,
            Some(step) => {
                (step.state, step.ended, step.ending) = (running, None, None);
                (step.since, step.is_noted) = (Instant::now(), false);
                Arc::clone(&step.tally)
            }
            None => {
                let at = steps.all.len();
                steps.index.insert(Arc::clone(name), at);
                let beside = steps.beside.entry(within.to_owned()).or_default();
                beside.push(at);
                let (tally, now) = (Tally::inside(around), Instant::now());
                steps.all.push(Known {
                    kind,
                    report: StepReport::new(name.to_string()),
                    state: running,
                    tally: Arc::clone(&tally),
                    began: now,
                    since: now,
                    ended: None,
                    ending: None,
                    has_begun: false,
                    is_called: false,
                    is_noted: false,
                });
                tally
            }
        };
        Some(Entered {
            steps: Arc::clone(self),
            name: Arc::clone(name),
            tally,
            running,
            state: State::Free,
            was_done: AtomicBool::new(false),
        })
    }

    /// The step goes on under the name that it had when the run came to it first. False if the program is in a step of this name.
    pub fn rename(&self, within: &str, entered: &mut Entered, name: &Arc<str>) -> bool {
        let steps = &mut *lock(&self.0);
        if steps.index.contains_key(name) {
            return false;
        }
        let Some(at) = steps.index.remove(&entered.name) else {
            return false;
        };
        steps.index.insert(Arc::clone(name), at);
        let new = Arc::clone(&entered.name);
        steps.renamed.insert(new, Arc::clone(name));
        steps.all[at].report.name = name.to_string();
        debug_assert!(name.starts_with(within));
        entered.name = Arc::clone(name);
        true
    }

    /// Notes that the job goes on without a step that has failed.
    pub fn failed(&self, name: &str, done: &Done) {
        if let Some(step) = lock(&self.0).get_mut(name) {
            step.state = State::Done;
            step.report.is_done(done);
        }
    }

    pub fn reached(&self, name: &str) -> bool {
        lock(&self.0).get(name).is_some_and(Known::is_step)
    }

    /// Whether this start has seen the step done, and nothing went wrong after that.
    pub fn is_done(&self, name: &str) -> bool {
        let steps = lock(&self.0);
        steps
            .get(name)
            .is_some_and(|step| step.state == State::Done)
    }

    /// Whether this start has seen the step done.
    pub fn was_done(&self, name: &str) -> bool {
        lock(&self.0).get(name).is_some_and(|step| step.report.done)
    }

    /// The steps the program has come to, at the top or inside of a part, also when that was worked on
    /// before. What is further in goes with the one around it.
    pub fn begun(&self, within: &str) -> Vec<String> {
        let steps = lock(&self.0);
        let begun = steps.directly(within).filter(|step| step.is_step());
        begun.map(|step| step.report.name.clone()).collect()
    }

    /// The steps this start has seen done, of all that can come before one inside of `within`: those
    /// beside it, and those beside the parts around it.
    pub fn seen_done(&self, within: &str) -> Vec<String> {
        let steps = lock(&self.0);
        let ends = within.match_indices(INSIDE);
        let ends = ends.map(|(at, inside)| at + inside.len());
        let levels = std::iter::once(0).chain(ends).map(|end| &within[..end]);
        let all = levels.flat_map(|level| steps.directly(level));
        let done = all.filter(|step| step.report.done);
        done.map(|step| step.report.name.clone()).collect()
    }

    /// Lets the steps inside of a part be used again, because the part is worked on again.
    pub fn free(&self, within: &str) {
        let Inner { beside, all, .. } = &mut *lock(&self.0);
        // Those further in are freed when the part they are in is worked on.
        for at in beside.get(within).into_iter().flatten() {
            all[*at].state = State::Free;
        }
    }

    /// The counts of the steps inside of a part.
    pub fn counts(&self, within: &str) -> Counts {
        let steps = lock(&self.0);
        let mut sum = Counts::default();
        for step in steps.directly(within) {
            sum += step.report.counts;
        }
        sum
    }

    /// Adds what was saved for a step that goes on.
    pub fn saved(&self, name: &str, counts: Counts) {
        if let Some(step) = lock(&self.0).get_mut(name) {
            step.report.counts += counts;
        }
    }

    pub fn reports(&self) -> Vec<StepReport> {
        let steps = lock(&self.0);
        let reports = steps.all.iter().filter(|step| step.is_step());
        let reports = reports.map(|step| StepReport {
            times: step.tally.all().times,
            ..step.report.clone()
        });
        reports.collect()
    }

    /// How long the program has been in the step.
    pub fn elapsed(&self, name: &str) -> Duration {
        let steps = lock(&self.0);
        let elapsed = steps.get(name).map(|step| match step.state {
            State::Running(_) => step.report.elapsed + step.since.elapsed(),
            _ => step.report.elapsed,
        });
        elapsed.unwrap_or_default()
    }

    /// What was not told yet of the steps at the top, and inside of them (R38).
    pub fn take_new(&self) -> Numbers {
        let mut new = Numbers::default();
        for step in lock(&self.0).directly("") {
            new = new.and(step.tally.take_new());
        }
        new
    }

    /// What the history does not have yet of the steps at the top (R38). Once it has their end, they do not come again.
    pub fn work(&self) -> Vec<Work> {
        let (steps, now) = (&mut *lock(&self.0), Instant::now());
        let mut all = vec![];
        for at in steps.beside.get("").into_iter().flatten() {
            let step = &mut steps.all[*at];
            if step.is_noted || !step.is_worth_a_word() {
                continue;
            }
            step.is_noted = step.ended.is_some();
            let ago = |at: Instant| now.saturating_duration_since(at);
            let (ending, failure) = step.ending.clone().unzip();
            let Numbers {
                parts,
                counts,
                times,
            } = step.tally.all();
            all.push(Work {
                step: step.report.name.as_str().into(),
                began: ago(step.began),
                ended: step.ended.map(ago),
                ending,
                failure: failure.flatten(),
                parts,
                counts,
                times,
            });
        }
        all
    }

    /// The history did not get this, so it has to come again.
    pub fn not_noted(&self, work: &[Work]) {
        let steps = &mut *lock(&self.0);
        for Work { step, .. } in work {
            if let Some(step) = steps.get_mut(step) {
                step.is_noted = false;
            }
        }
    }

    /// The start is over, so it is not in any of them any more. The job has not waited for those that are left.
    pub fn leave(&self, ending: &'static str) {
        let now = Instant::now();
        for step in &mut lock(&self.0).all {
            if step.ended.is_none() {
                step.ended = Some(now);
                step.ending.get_or_insert((ending, None));
            }
        }
    }

    /// The steps at the top that the program is in.
    pub fn at_work(&self) -> Vec<AtWork> {
        let steps = lock(&self.0);
        let at_work = steps.directly("").filter(|step| step.ended.is_none());
        let at_work = at_work.map(|step| AtWork {
            step: step.report.name.clone(),
            tally: Arc::clone(&step.tally),
            began: step.began,
            is_called: step.is_called,
        });
        at_work.collect()
    }

    /// What this start has done for a step.
    #[cfg(test)]
    pub fn numbers(&self, step: &str) -> Numbers {
        lock(&self.0).get(step).expect("it is there").tally.all()
    }
}

/// How far a step has come that the program is in.
pub(crate) struct AtWork {
    pub step: String,
    pub tally: Arc<Tally>,
    pub began: Instant,
    /// Whether a function works for it that has no part.
    pub is_called: bool,
}

/// A step the program is in.
pub(crate) struct Entered {
    steps: Arc<Steps>,
    /// The one that the run knows it by.
    pub name: Arc<str>,
    /// What this start has done for it.
    pub tally: Arc<Tally>,
    running: State,
    /// What comes after it.
    state: State,
    /// Whether another start had done it before this one came to it.
    was_done: AtomicBool,
}

impl Entered {
    pub fn done(&mut self, done: &Done) {
        self.state = State::Done;
        if let Some(step) = lock(&self.steps.0).get_mut(&self.name) {
            // Not if the job comes to it once more, and others were faster since this start has worked on it.
            step.report.already_done = self.was_done_before() && !step.has_begun;
            step.report.is_done(done);
        }
    }

    /// A function works for the step without having a part, for as long as the result of this lives.
    pub fn calls(&self) -> Called<'_> {
        self.is_called(true);
        Called(self)
    }

    fn is_called(&self, is_called: bool) {
        if let Some(step) = lock(&self.steps.0).get_mut(&self.name) {
            step.is_called = is_called;
        }
    }

    /// For what each start does, which the database never hears of.
    pub fn passed(&mut self) {
        self.state = State::Done;
    }

    /// The database says so the first time that it is asked.
    pub fn was_done(&self) {
        self.was_done.store(true, Relaxed);
    }

    pub fn was_done_before(&self) -> bool {
        self.was_done.load(Relaxed)
    }

    /// How long the program has been in it. Asking whether it is done is no work on it.
    pub fn elapsed(&self) -> Duration {
        let since = lock(&self.steps.0).get(&self.name).map(|step| step.since);
        match since {
            Some(since) if !self.was_done_before() => since.elapsed(),
            _ => Duration::ZERO,
        }
    }

    /// This start does something for it.
    pub fn begins(&self) {
        if let Some(step) = lock(&self.steps.0).get_mut(&self.name) {
            step.has_begun = true;
        }
    }

    /// What has become of it in this start.
    pub fn ends(&self, ended: Ended) {
        if let Some(step) = lock(&self.steps.0).get_mut(&self.name) {
            step.ending = Some(ended);
        }
    }

    /// For a step that is done and returns an error all the same. The job may come to it once more.
    pub fn allow_again(&mut self) {
        self.state = State::Free;
    }
}

/// Made by [`Entered::calls`].
pub(crate) struct Called<'a>(&'a Entered);

impl Drop for Called<'_> {
    fn drop(&mut self) {
        self.0.is_called(false);
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        let elapsed = self.elapsed();
        let steps = &mut *lock(&self.steps.0);
        // The job can have left this behind, and another step has the name by now.
        let own = |step: &&mut Known| step.state == self.running;
        if let Some(step) = steps.get_mut(&self.name).filter(own) {
            step.state = self.state;
            step.report.elapsed += elapsed;
            step.ended = Some(Instant::now());
            // The job has dropped it. But a step that was done before is not worth a word.
            if step.is_worth_a_word() {
                step.ending.get_or_insert(("failed", None));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A step that is tried again goes on with its numbers, and what is done inside of its parts is among them.
    #[test]
    fn a_step_keeps_its_numbers() {
        let steps = Arc::<Steps>::default();
        let (outer, inner) = (Arc::from("files"), Arc::from("files[0] > load"));
        let one = Numbers {
            parts: 1,
            ..Numbers::default()
        };
        for tries in 1..=2 {
            let outer = steps.enter(Kind::Step, "", &outer, None).unwrap();
            let part = Tally::inside(Some(&outer.tally));
            let within = "files[0] > ";
            let inner = steps.enter(Kind::Step, within, &inner, Some(&part));
            let inner = inner.unwrap();
            inner.tally.add(one);
            assert_eq!(inner.tally.all().parts, tries);
            assert_eq!(outer.tally.all().parts, tries);
        }
    }
}
