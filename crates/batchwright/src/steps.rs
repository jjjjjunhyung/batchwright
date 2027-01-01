//! The steps a start has come to (R7).

use crate::progress::Tally;
use crate::shared::lock;
use crate::step::INSIDE;
use crate::store::{Counts, Done, StepInfo};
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
    /// The counts of all starts and processes if the step is done, else what this start saved.
    pub counts: Counts,
    /// How long this start was in the step, also while another process worked on it. Nothing for a step that another
    /// start has done before.
    pub elapsed: Duration,
    /// Why the step has failed, if the job has gone on without it, see [`Cx::go_on_without`](crate::Cx::go_on_without).
    pub failure: Option<String>,
}

impl StepReport {
    /// A step of a run that was completed before.
    pub(crate) fn of_the_past(step: StepInfo) -> Self {
        StepReport {
            name: step.step,
            done: true,
            counts: step.counts,
            elapsed: Duration::ZERO,
            failure: step.failure,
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
    reports: Vec<StepReport>,
    states: Vec<State>,
    tallies: Vec<Arc<Tally>>,
    /// How often the program has come to a step.
    entered: usize,
    index: HashMap<Arc<str>, usize>,
    /// Those that go on under an old name, and which one that is.
    renamed: HashMap<Arc<str>, Arc<str>>,
    /// Those beside each other, by what their names begin with. There can be thousands of parts with
    /// steps of their own, and nobody looks through all of them for the ones in one part.
    beside: HashMap<String, Vec<usize>>,
}

impl Inner {
    /// The steps whose names begin with this, but not those further in.
    fn directly(&self, within: &str) -> &[usize] {
        self.beside.get(within).map_or(&[], Vec::as_slice)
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
        within: &str,
        name: &Arc<str>,
        around: Option<&Arc<Tally>>,
    ) -> Option<Entered> {
        let steps = &mut *lock(&self.0);
        let name = &Arc::clone(steps.renamed.get(name).unwrap_or(name));
        steps.entered += 1;
        let running = State::Running(steps.entered);
        let tally = match steps.index.get(name) {
            Some(&at) if steps.states[at] != State::Free => return None,
            Some(&at) => {
                steps.states[at] = running;
                Arc::clone(&steps.tallies[at])
            }
            None => {
                let at = steps.reports.len();
                steps.index.insert(Arc::clone(name), at);
                let beside = steps.beside.entry(within.to_owned()).or_default();
                beside.push(at);
                steps.states.push(running);
                let tally = Tally::inside(around);
                steps.tallies.push(Arc::clone(&tally));
                steps.reports.push(StepReport {
                    name: name.to_string(),
                    done: false,
                    counts: Counts::default(),
                    elapsed: Duration::ZERO,
                    failure: None,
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
            since: Instant::now(),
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
        steps.reports[at].name = name.to_string();
        debug_assert!(name.starts_with(within));
        entered.name = Arc::clone(name);
        true
    }

    /// Notes that the job goes on without a step that has failed.
    pub fn failed(&self, name: &str, done: &Done) {
        let steps = &mut *lock(&self.0);
        if let Some(at) = steps.index.get(name).copied() {
            steps.states[at] = State::Done;
            steps.reports[at].is_done(done);
        }
    }

    pub fn reached(&self, name: &str) -> bool {
        lock(&self.0).index.contains_key(name)
    }

    /// Whether this start has seen the step done, and nothing went wrong after that.
    pub fn is_done(&self, name: &str) -> bool {
        let steps = &*lock(&self.0);
        let state = steps.index.get(name).map(|at| steps.states[*at]);
        state == Some(State::Done)
    }

    /// Whether this start has seen the step done.
    pub fn was_done(&self, name: &str) -> bool {
        let steps = &*lock(&self.0);
        let report = steps.index.get(name).map(|at| &steps.reports[*at]);
        report.is_some_and(|report| report.done)
    }

    /// The steps the program has come to, at the top or inside of a part, also when that was worked on
    /// before. What is further in goes with the one around it.
    pub fn begun(&self, within: &str) -> Vec<String> {
        let steps = &*lock(&self.0);
        let begun = steps.directly(within).iter();
        begun.map(|at| steps.reports[*at].name.clone()).collect()
    }

    /// The steps this start has seen done, of all that can come before one inside of `within`: those
    /// beside it, and those beside the parts around it.
    pub fn seen_done(&self, within: &str) -> Vec<String> {
        let steps = &*lock(&self.0);
        let ends = within.match_indices(INSIDE);
        let ends = ends.map(|(at, inside)| at + inside.len());
        let levels = std::iter::once(0).chain(ends).map(|end| &within[..end]);
        let all = levels.flat_map(|level| steps.directly(level));
        let all = all.map(|at| &steps.reports[*at]);
        let done = all.filter(|report| report.done);
        done.map(|report| report.name.clone()).collect()
    }

    /// Lets the steps inside of a part be used again, because the part is worked on again.
    pub fn free(&self, within: &str) {
        let steps = &mut *lock(&self.0);
        // Those further in are freed when the part they are in is worked on.
        for at in steps.beside.get(within).into_iter().flatten() {
            steps.states[*at] = State::Free;
        }
    }

    /// The counts of the steps inside of a part.
    pub fn counts(&self, within: &str) -> Counts {
        let steps = &*lock(&self.0);
        let mut sum = Counts::default();
        for at in steps.directly(within) {
            sum += steps.reports[*at].counts;
        }
        sum
    }

    /// Adds what was saved for a step that goes on.
    pub fn saved(&self, name: &str, counts: Counts) {
        let steps = &mut *lock(&self.0);
        if let Some(at) = steps.index.get(name) {
            steps.reports[*at].counts += counts;
        }
    }

    pub fn reports(&self) -> Vec<StepReport> {
        lock(&self.0).reports.clone()
    }

    /// What this start has done for a step.
    #[cfg(test)]
    pub fn numbers(&self, step: &str) -> crate::progress::Numbers {
        let steps = lock(&self.0);
        steps.tallies[steps.index[step]].all()
    }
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
    since: Instant,
    /// Whether another start had done it before this one came to it.
    was_done: AtomicBool,
}

impl Entered {
    pub fn done(&mut self, done: &Done) {
        self.state = State::Done;
        let steps = &mut *lock(&self.steps.0);
        steps.reports[steps.index[&self.name]].is_done(done);
    }

    /// The database says so the first time that it is asked.
    pub fn was_done(&self) {
        self.was_done.store(true, Relaxed);
    }

    /// How long the program has been in it. Asking whether it is done is no work on it.
    pub fn elapsed(&self) -> Duration {
        match self.was_done.load(Relaxed) {
            true => Duration::ZERO,
            false => self.since.elapsed(),
        }
    }

    /// For a step that is done and returns an error all the same. The job may come to it once more.
    pub fn allow_again(&mut self) {
        self.state = State::Free;
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        let steps = &mut *lock(&self.steps.0);
        let Some(at) = steps.index.get(&self.name).copied() else {
            return;
        };
        // The job can have left this behind, and another step has the name by now.
        if steps.states[at] == self.running {
            steps.states[at] = self.state;
            steps.reports[at].elapsed += self.elapsed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progress::Numbers;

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
            let outer = steps.enter("", &outer, None).unwrap();
            let part = Tally::inside(Some(&outer.tally));
            let inner = steps.enter("files[0] > ", &inner, Some(&part)).unwrap();
            inner.tally.add(one);
            assert_eq!(inner.tally.all().parts, tries);
            assert_eq!(outer.tally.all().parts, tries);
        }
    }
}
