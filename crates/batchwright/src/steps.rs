//! The steps a start has come to (R7).

use crate::shared::lock;
use crate::step::INSIDE;
use crate::store::Counts;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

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
}

#[derive(Default)]
pub(crate) struct Steps(Mutex<Inner>);

#[derive(Default)]
struct Inner {
    /// In the order the program came to them.
    reports: Vec<StepReport>,
    states: Vec<State>,
    /// How often the program has come to a step.
    entered: usize,
    index: HashMap<Arc<str>, usize>,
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
    /// it already, or was.
    pub fn enter(self: &Arc<Self>, within: &str, name: &Arc<str>) -> Option<Entered> {
        let steps = &mut *lock(&self.0);
        steps.entered += 1;
        let running = State::Running(steps.entered);
        match steps.index.get(name) {
            Some(&at) if steps.states[at] != State::Free => return None,
            Some(&at) => steps.states[at] = running,
            None => {
                let at = steps.reports.len();
                steps.index.insert(Arc::clone(name), at);
                let beside = steps.beside.entry(within.to_owned()).or_default();
                beside.push(at);
                steps.states.push(running);
                steps.reports.push(StepReport {
                    name: name.to_string(),
                    done: false,
                    counts: Counts::default(),
                });
            }
        }
        Some(Entered {
            steps: Arc::clone(self),
            name: Arc::clone(name),
            running,
            state: State::Free,
        })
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
}

/// A step the program is in.
pub(crate) struct Entered {
    steps: Arc<Steps>,
    name: Arc<str>,
    running: State,
    /// What comes after it.
    state: State,
}

impl Entered {
    pub fn done(&mut self, counts: Counts) {
        self.state = State::Done;
        let steps = &mut *lock(&self.steps.0);
        let report = &mut steps.reports[steps.index[&self.name]];
        (report.done, report.counts) = (true, counts);
    }

    /// For a step that is done and returns an error all the same. The job may come to it once more.
    pub fn allow_again(&mut self) {
        self.state = State::Free;
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        let steps = &mut *lock(&self.steps.0);
        let state = steps.index.get(&self.name).map(|at| &mut steps.states[*at]);
        // The job can have left this behind, and another step has the name by now.
        if let Some(state) = state.filter(|state| **state == self.running) {
            *state = self.state;
        }
    }
}
