//! What a case has to leave behind: the same as a run of 0.1.0 that nobody has disturbed. Only what was sent can be in doubt,
//! and the rules say how.

use crate::scene::Story;
use crate::server::{Part, Reject, State};
use crate::work::{By, Look, Said, Told};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;

/// A run that nobody has disturbed.
#[derive(Debug, Clone, PartialEq)]
pub struct Reference {
    /// What it has returned.
    pub value: Value,
    /// What it has left in the database.
    pub state: State,
    /// What an operator sees of it.
    pub look: Look,
    /// What its process has said.
    pub said: Vec<Said>,
}

/// The steps that send at most once. An item of theirs can be recorded instead of being sent (R22, R23).
const ONCE: [&str; 3] = ["mails", "pushes", "files[4] > mail"];

/// The steps that note for each item whether it was sent.
const NOTED: &str = "mails";

/// A step has one of two names, by the program that has begun it.
fn name(step: &str) -> String {
    match step {
        "import" => "load".into(),
        step => step.into(),
    }
}

/// The number of an item is at the end of its key.
fn number(position: &str) -> i64 {
    let digits = position.trim_end_matches(|c: char| !c.is_ascii_digit());
    let begin = digits.trim_end_matches(|c: char| c.is_ascii_digit()).len();
    digits[begin..].parse().unwrap_or(-1)
}

/// In the words of the program, a step inside of a part has its own name.
fn is_of(step: &str, said: &str) -> bool {
    step == said || step.ends_with(&format!(" > {said}"))
}

impl Reference {
    /// What is different in another run that nobody has disturbed, perhaps with another version.
    pub fn differences(&self, other: &Reference) -> Vec<String> {
        let mut findings = Findings(vec![]);
        findings.same("the value", &[text(&self.value)], &[text(&other.value)]);
        findings.state(&self.state, &other.state);
        findings.same("rejects", &self.state.rejects, &other.state.rejects);
        findings.same("written", &self.state.written, &other.state.written);
        findings.same("parts", &self.state.parts, &other.state.parts);
        // How often a function is called in a transaction is not compared: a later version can look for a bad item in another way.
        let calls = |said| Calls::new(said).all();
        findings.same("calls", &calls(&self.said), &calls(&other.said));
        findings.0
    }

    /// What an operator with one of the versions sees of a run that is completed, if that is not right.
    pub fn compare(&self, by: By, seen: &Look) -> Vec<String> {
        let mut findings = Findings(vec![]);
        let what = |of: &Look| {
            let value = of.value.as_ref().map(text);
            let steps = of.steps.iter().filter(|step| !ONCE.contains(&&*step.0));
            // Nobody works on the parts of `files`, but one of them has a step that sends.
            let steps = steps.map(|(step, parts, done, counts)| match &**step {
                "files" => format!("{step} {parts} {done}"),
                _ => format!("{} {parts} {done} {counts:?}", name(step)),
            });
            let mut all: Vec<_> = steps.collect();
            all.push(format!("{} {value:?}", of.state));
            all.sort();
            all
        };
        let wants = what(&self.look);
        findings.same(&format!("what {by:?} sees"), &wants, &what(seen));
        let rejects = seen.rejects.iter().filter(|one| !ONCE.contains(&&*one.0));
        let rejects = rejects.count();
        let want = self.look.rejects.iter();
        let want = want.filter(|one| !ONCE.contains(&&*one.0)).count();
        findings.expect(rejects == want, || {
            format!("{by:?} sees {rejects} rejects of steps that do not send once, and not {want}")
        });
        findings.0
    }
}

fn text(value: &Value) -> String {
    value.to_string()
}

/// Collects what is wrong.
struct Findings(Vec<String>);

impl Findings {
    fn expect(&mut self, holds: bool, what: impl FnOnce() -> String) {
        if !holds {
            self.0.push(what());
        }
    }

    /// In any order, but each as often as it should be there.
    fn same<T: Ord + Debug + Clone>(&mut self, what: &str, want: &[T], found: &[T]) {
        let mut counted = BTreeMap::<T, i64>::new();
        want.iter()
            .for_each(|one| *counted.entry(one.clone()).or_default() += 1);
        found
            .iter()
            .for_each(|one| *counted.entry(one.clone()).or_default() -= 1);
        let missing = counted.iter().filter(|(_, n)| **n > 0);
        let more = counted.iter().filter(|(_, n)| **n < 0);
        for (which, all) in [
            ("missing", missing.collect::<Vec<_>>()),
            ("too many", more.collect()),
        ] {
            if !all.is_empty() {
                let few: Vec<_> = all.iter().take(5).map(|(one, _)| one).collect();
                self.0
                    .push(format!("{what}: {} {which}, such as {few:?}", all.len()));
            }
        }
    }

    /// What is the same for all runs that are completed, also if items are in doubt.
    fn state(&mut self, want: &State, found: &State) {
        self.same(
            "run",
            std::slice::from_ref(&want.run),
            std::slice::from_ref(&found.run),
        );
        let steps = |state: &State| {
            // An old name is only there if the run was begun with the new one.
            let all = state.steps.iter().filter(|step| step.2.is_none());
            let all = all.map(|(step, parts, _, has_failed)| (name(step), *parts, *has_failed));
            all.collect::<Vec<_>>()
        };
        self.same("steps", &steps(want), &steps(found));
        self.expect(found.leases == 0, || {
            format!("{} leases are left of parts that are done", found.leases)
        });
    }
}

/// Compares what is there with what has to be there.
pub fn check(reference: &Reference, state: &State, story: &Story) -> Vec<String> {
    let mut findings = Findings(vec![]);
    let want_state = &reference.state;
    findings.state(want_state, state);
    let processes = &story.processes[story.round_from..];
    let said = || processes.iter().flat_map(|process| &process.said);
    for said in said() {
        if let Said::Told(Told::Completed { value, .. }) = said {
            findings.expect(*value == reference.value, || {
                format!("a start returned {value}, and not {}", reference.value)
            });
        }
    }

    // What sends at most once is looked at by itself.
    let rejects = |state: &State, once: bool| {
        let all = state
            .rejects
            .iter()
            .filter(|one| ONCE.contains(&&*one.0) == once);
        let all = all.map(|(step, part, position, kind)| {
            (name(step), *part, position.clone(), kind.clone())
        });
        all.collect::<Vec<_>>()
    };
    findings.same(
        "rejects",
        &rejects(want_state, false),
        &rejects(state, false),
    );
    let written = |state: &State| {
        let all = state.written.iter().filter(|(step, ..)| step != NOTED);
        all.cloned().collect::<Vec<_>>()
    };
    findings.same("written", &written(want_state), &written(state));
    parts(&mut findings, want_state, state);

    let calls = Calls::new(said());
    let wants = Calls::new(&reference.said);
    for (step, want) in &wants.ran {
        let first = calls.ran.get(step).copied().unwrap_or_default();
        findings.expect(first.all >= want.all && first.as_new <= want.all, || {
            format!("{step} was run {first:?}, and not once as new")
        });
    }
    for (step, want) in &wants.sent {
        let sent = calls.sent.get(step).cloned().unwrap_or_default();
        match ONCE.iter().find(|once| is_of(once, step)) {
            Some(once) => {
                let rejects = (&rejects(want_state, true)[..], &rejects(state, true)[..]);
                sent_once(&mut findings, once, (want, &sent), rejects, &state.written);
            }
            None => sent_again(&mut findings, step, want, &sent),
        }
    }
    // Each crash leaves one chunk of each part in doubt at most.
    let interrupted = processes.iter().filter(|one| one.is_interrupted);
    let most: usize = interrupted.map(|one| one.life.manner.chunk).sum();
    for (step, part, doubts) in doubts(state) {
        findings.expect(doubts <= most, || {
            format!("{doubts} items of {step}[{part}] are in doubt, and only {most} can be")
        });
    }
    findings.0
}

/// How many items of each part that sends at most once are in doubt.
fn doubts(state: &State) -> Vec<(String, i32, usize)> {
    let parts = state
        .parts
        .iter()
        .filter(|part| ONCE.contains(&&*part.step));
    let count = |part: &Part| {
        let its = |one: &&Reject| (&one.0, one.1, &*one.3) == (&part.step, part.part, "doubt");
        state.rejects.iter().filter(its).count()
    };
    parts
        .map(|part| (part.step.clone(), part.part, count(part)))
        .collect()
}

fn parts(findings: &mut Findings, want: &State, found: &State) {
    let all = |state: &State| {
        let each = state.parts.iter().cloned().map(|mut part| {
            part.step = name(&part.step);
            if ONCE.contains(&&*part.step) || part.step == "files" && part.part == 4 {
                // Whatever was not sent is in doubt, also an item that would have been a bad one.
                let [read, written, rejected, doubt] = part.counts;
                part.counts = [read, written + rejected + doubt, 0, 0];
            }
            part
        });
        each.collect::<Vec<_>>()
    };
    findings.same("parts", &all(want), &all(found));
    for (step, number, doubts) in doubts(found) {
        let mut its = found.parts.iter();
        let its = its.find(|part| part.step == step && part.part == number);
        let count = its.map_or(0, |part| part.counts[3]);
        findings.expect(count == doubts as i64, || {
            format!("{step}[{number}] counts {count} in doubt, and {doubts} are recorded")
        });
    }
}

/// How often something was done, and how often of these as if it was the first time.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Times {
    all: u32,
    as_new: u32,
}

impl Times {
    fn add(&mut self, again: bool) {
        self.all += 1;
        self.as_new += u32::from(!again);
    }
}

/// What was done outside of a transaction.
#[derive(Default)]
struct Calls {
    ran: BTreeMap<String, Times>,
    sent: BTreeMap<String, BTreeMap<i64, Times>>,
}

impl Calls {
    fn new<'a>(said: impl IntoIterator<Item = &'a Said>) -> Self {
        let mut calls = Calls::default();
        for said in said {
            match said {
                Said::Ran { what, again } => {
                    calls.ran.entry(what.clone()).or_default().add(*again);
                }
                Said::Sent { step, again, ids } => {
                    let step = calls.sent.entry(step.clone()).or_default();
                    ids.iter()
                        .for_each(|id| step.entry(*id).or_default().add(*again));
                }
                Said::At(_) | Said::HeldUp | Said::Told(_) => {}
            }
        }
        calls
    }

    fn all(self) -> Vec<String> {
        let ran = self.ran.iter().map(|ran| format!("ran {ran:?}"));
        let sent = self
            .sent
            .iter()
            .flat_map(|(step, sent)| sent.iter().map(move |sent| format!("sent {step} {sent:?}")));
        ran.chain(sent).collect()
    }
}

/// The items of a step that were sent, by their numbers.
type Sent = BTreeMap<i64, Times>;

/// Everything goes out, and whatever goes out once more is called so (R22).
fn sent_again(findings: &mut Findings, step: &str, want: &Sent, sent: &Sent) {
    let ids = |sent: &Sent| sent.keys().copied().collect::<Vec<_>>();
    findings.same(&format!("sent by {step}"), &ids(want), &ids(sent));
    let twice: Vec<_> = sent.iter().filter(|(_, times)| times.as_new > 1).collect();
    findings.expect(twice.is_empty(), || {
        format!("{step} has sent items more than once as if it was the first time: {twice:?}")
    });
}

/// Each item goes out once, or it is recorded (R23).
fn sent_once(
    findings: &mut Findings,
    step: &str,
    (want, sent): (&Sent, &Sent),
    (rejects, found): (&[Reject], &[Reject]),
    written: &[(String, i64, i64)],
) {
    let of = |rejects: &[Reject]| {
        let mut all = BTreeMap::<i64, Vec<String>>::new();
        for (_, _, position, kind) in rejects.iter().filter(|one| one.0 == step) {
            let kinds = all.entry(number(position)).or_default();
            kinds.push(kind.clone());
        }
        all
    };
    let (bad, found) = (of(rejects), of(found));
    let ids = want.keys().chain(sent.keys());
    let ids: BTreeSet<_> = ids.chain(bad.keys()).chain(found.keys()).collect();
    for id in ids {
        let times = sent.get(id).copied().unwrap_or_default();
        let why: Vec<_> = found
            .get(id)
            .into_iter()
            .flatten()
            .map(String::as_str)
            .collect();
        let is_right = match &why[..] {
            [] => want.contains_key(id) && times.all == 1,
            ["doubt"] if want.contains_key(id) => times.all <= 1,
            // It may have been on its way out when the process died.
            ["doubt" | "send"] => bad.contains_key(id) && times.all == 0,
            _ => false,
        };
        findings.expect(is_right, || {
            format!("item {id} of {step} was sent {times:?}, and is recorded as {why:?}")
        });
        if step == NOTED {
            let notes = written.iter().filter(|row| (&*row.0, row.1) == (step, *id));
            let notes: Vec<_> = notes.map(|row| row.2).collect();
            findings.expect(notes == [i64::from(why.is_empty())], || {
                format!("item {id} of {step} is recorded as {why:?}, and noted as {notes:?}")
            });
        }
    }
}
