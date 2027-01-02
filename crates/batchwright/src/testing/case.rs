//! One time that a test is run: what goes wrong in it, and what the job has done.

use super::act::{Act, What, ordinal};
use crate::log::info;
use crate::shared::{Which, lock};
use crate::store::{Claim, Save};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::MutexGuard;

/// Of what only differs in the number of a chunk or a part so many are tried.
const ALIKE: usize = 10;

/// How many things a start shows of what it has done, from its beginning and from its end.
const SHOWN: usize = 8;

/// Something that goes wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Trouble {
    fault: Fault,
    at: Moment,
}

/// In the order in which they are tried. Most mistakes show when a process dies, and that is the easiest to understand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Fault {
    /// The process dies.
    Dies,
    /// The database undoes the transaction at its end, as after a deadlock.
    Undoes,
    /// The process is asked to stop.
    Stops,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Moment {
    /// Which start this is in, from 1 on.
    start: usize,
    when: When,
    act: Act,
    /// How often the start has done something of this kind, with this time.
    nth: u64,
    /// The same for this act alone, or how often its function has waited.
    times: u64,
}

impl Moment {
    /// Whether this is the same moment in another case. Not by the names, because these can have a random number or a time in them, and then
    /// the crash has to come all the same. And of several parts at once it can be another one that comes first.
    fn is(&self, other: &Moment) -> bool {
        let kind = |at: &Moment| {
            let wait = (at.when == When::Since).then_some(at.times);
            (at.start, at.when, at.act.what, at.nth, wait)
        };
        kind(self) == kind(other)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum When {
    Before,
    After,
    /// A function works that has begun after this, and it waits for something.
    Since,
}

/// What is planned for a time.
#[derive(Debug)]
pub(super) enum Plan {
    Nothing,
    Trouble(Trouble),
    /// The process dies after so many chunks.
    Chunks(u64),
}

/// What becomes of a process now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Goes {
    On,
    Dies,
    /// It goes on, but the store undoes the transaction.
    Undoes,
    Stops,
}

#[derive(Debug)]
pub(super) struct Case {
    pub plan: Plan,
    so_far: Mutex<SoFar>,
    turns: tokio::sync::Mutex<()>,
}

/// What has happened so far.
#[derive(Debug, Default)]
struct SoFar {
    starts: usize,
    moments: Vec<Moment>,
    /// How many things of each kind this start has done, and how often each one.
    kinds: HashMap<(When, What), u64>,
    times: HashMap<(When, Act), u64>,
    /// What the functions have begun with that work now, and how often the start has done something of this kind.
    at_work: Vec<(Act, u64)>,
    /// How many chunks of each part are saved, and whether it is noted that the next one goes out.
    parts: HashMap<Which, (u64, bool)>,
    chunks: u64,
    /// When that has gone wrong which was planned.
    went_wrong: Option<Moment>,
    /// Whether there was a job, and whether one of them keeps its run in a database.
    has_job: bool,
    has_database: bool,
    /// The time of the longest start that has come to its end.
    longest: Duration,
}

impl SoFar {
    /// Comes to a moment, and says which one it is.
    fn come(&mut self, when: When, act: &Act, nth: Option<u64>) -> Moment {
        let nth = nth.unwrap_or_else(|| {
            let nth = self.kinds.entry((when, act.what)).or_default();
            *nth += 1;
            *nth
        });
        let times = self.times.entry((when, act.clone())).or_default();
        *times += 1;
        let moment = Moment {
            start: self.starts,
            when,
            act: act.clone(),
            nth,
            times: *times,
        };
        self.moments.push(moment.clone());
        moment
    }
}

impl Case {
    pub fn new(plan: Plan) -> Self {
        Case {
            plan,
            so_far: Mutex::default(),
            turns: tokio::sync::Mutex::default(),
        }
    }

    /// If chunks are counted, one is saved after the other. Otherwise those of other parts could still come after the last one.
    pub async fn turn(&self) -> Option<MutexGuard<'_, ()>> {
        match self.plan {
            Plan::Chunks(_) => Some(self.turns.lock().await),
            _ => None,
        }
    }

    /// The program is started once more.
    pub fn starts(&self) {
        let mut so_far = lock(&self.so_far);
        so_far.starts += 1;
        so_far.kinds.clear();
        so_far.times.clear();
        so_far.at_work.clear();
    }

    /// The program has returned after this time.
    pub fn took(&self, time: Duration) {
        let mut so_far = lock(&self.so_far);
        so_far.longest = so_far.longest.max(time);
    }

    pub fn longest(&self) -> Duration {
        lock(&self.so_far).longest
    }

    pub fn has_job(&self, in_database: bool) {
        let mut so_far = lock(&self.so_far);
        so_far.has_job = true;
        so_far.has_database |= in_database;
    }

    /// Whether there was a job, and whether one of them keeps its run in a database.
    pub fn jobs(&self) -> (bool, bool) {
        let so_far = lock(&self.so_far);
        (so_far.has_job, so_far.has_database)
    }

    /// Whether no job has done anything yet. One that has died before that is no such case: another process can have done all of it since.
    pub fn is_idle(&self) -> bool {
        let so_far = lock(&self.so_far);
        let mut moments = so_far.moments.iter();
        so_far.went_wrong.is_none() && !moments.any(|moment| moment.when == When::After)
    }

    /// What has gone wrong, if it has. With several parts at once it can have been at another one of them than planned.
    pub fn trouble(&self) -> Option<Trouble> {
        let at = lock(&self.so_far).went_wrong.clone()?;
        match &self.plan {
            Plan::Trouble(Trouble { fault, .. }) => Some(Trouble { fault: *fault, at }),
            _ => None,
        }
    }

    /// How many chunks of a part are saved, and whether it is noted that the next one goes out.
    pub fn of_part(&self, claim: &Claim) -> (u64, bool) {
        let so_far = lock(&self.so_far);
        let which = (Arc::clone(&claim.at.step), claim.part);
        so_far.parts.get(&which).copied().unwrap_or_default()
    }

    pub fn saved(&self, claim: &Claim, save: &Save, act: &Act) {
        let mut so_far = lock(&self.so_far);
        let chunks = u64::from(save.position.is_some());
        so_far.chunks += chunks;
        let which = (Arc::clone(&claim.at.step), claim.part);
        let part = so_far.parts.entry(which).or_default();
        *part = (part.0 + chunks, act.what == What::Noted);
    }

    /// The job is about to do this.
    pub fn before(&self, act: &Act) -> Goes {
        let mut so_far = lock(&self.so_far);
        so_far.at_work.retain(|(other, _)| !act.is_after(other));
        let moment = so_far.come(When::Before, act, None);
        self.goes(&mut so_far, moment)
    }

    /// Nothing came of that. The job may be about to do the same again.
    pub fn was_nothing(&self, act: &Act) {
        let mut so_far = lock(&self.so_far);
        let so_far = &mut *so_far;
        let nth = so_far.kinds.get_mut(&(When::Before, act.what));
        let times = so_far.times.get_mut(&(When::Before, act.clone()));
        nth.into_iter().chain(times).for_each(|count| *count -= 1);
        let is_it = |moment: &Moment| moment.when == When::Before && moment.act == *act;
        let at = so_far.moments.iter().rposition(is_it);
        at.map(|at| so_far.moments.remove(at));
    }

    /// The job has done this.
    pub fn after(&self, act: &Act) -> Goes {
        let mut so_far = lock(&self.so_far);
        let moment = so_far.come(When::After, act, None);
        if let What::Took | What::Noted = act.what {
            so_far.at_work.push((act.clone(), moment.nth));
        }
        let goes = self.goes(&mut so_far, moment);
        match self.plan {
            Plan::Chunks(chunks) if so_far.chunks >= chunks => Goes::Dies,
            _ => goes,
        }
    }

    /// The program waits, and not for an answer of its store.
    pub fn waits(&self) -> Goes {
        let mut so_far = lock(&self.so_far);
        let Some((act, nth)) = so_far.at_work.last().cloned() else {
            return Goes::On;
        };
        let moment = so_far.come(When::Since, &act, Some(nth));
        self.goes(&mut so_far, moment)
    }

    fn goes(&self, so_far: &mut SoFar, moment: Moment) -> Goes {
        let Plan::Trouble(trouble) = &self.plan else {
            return Goes::On;
        };
        if !trouble.at.is(&moment) {
            return Goes::On;
        }
        so_far.went_wrong = Some(moment.clone());
        let (fault, at) = (trouble.fault, moment);
        info!("this test wants it: {}", Trouble { fault, at });
        match fault {
            Fault::Dies => Goes::Dies,
            Fault::Undoes => Goes::Undoes,
            Fault::Stops => Goes::Stops,
        }
    }

    /// Everything that can go wrong in a test that takes the same way as this one.
    pub fn troubles(&self) -> Vec<Trouble> {
        let so_far = lock(&self.so_far);
        let moments = &so_far.moments;
        let mut all = vec![];
        for (n, at) in moments.iter().enumerate() {
            // What is saved of this part next.
            let next = || {
                let is_save = |next: &&Moment| {
                    let (this, its) = (&at.act, &next.act);
                    (&this.of, this.part) == (&its.of, its.part) && is_save(its.what)
                };
                let mut next = moments[n..].iter().filter(|next| next.when == When::Before);
                next.find(is_save).map(|next| next.act.what)
            };
            let faults: &[Fault] = match (at.when, at.act.what) {
                // Only these functions are told that they may have done their work before. All others begin anew.
                (When::Since, _) => match next() {
                    Some(What::Sent | What::Done) => &[Fault::Dies],
                    _ => &[],
                },
                // Between this and the save a function works, and another one has worked before. Elsewhere only one of the two does.
                (When::Before, What::Written) => match next() {
                    Some(What::Saved) => &[Fault::Dies],
                    _ => &[],
                },
                (When::Before, What::Saved | What::Sent | What::Done) => {
                    &[Fault::Dies, Fault::Undoes, Fault::Stops]
                }
                (When::After, What::Took) => &[Fault::Dies, Fault::Stops],
                (When::Before | When::After, _) => &[Fault::Dies],
            };
            all.extend(faults.iter().map(|fault| Trouble {
                fault: *fault,
                at: at.clone(),
            }));
        }
        let mut some = some_of_each(all);
        some.sort_by_key(|trouble| trouble.fault);
        some
    }

    /// What the job has done in each start, in words.
    pub fn story(&self) -> String {
        let so_far = lock(&self.so_far);
        let done = |start: usize| {
            let its = so_far.moments.iter();
            let its = its.filter(|at| at.start == start && at.when == When::After);
            let its: Vec<_> = its.map(|at| at.act.to_string()).collect();
            match its.len() {
                0 => "nothing".into(),
                many if many > 2 * SHOWN => {
                    let (first, last) = (&its[..SHOWN], &its[many - SHOWN..]);
                    format!("{}, .., {}", first.join(", "), last.join(", "))
                }
                _ => its.join(", "),
            }
        };
        // A program that fails each time does the same each time.
        let mut all: Vec<(usize, usize, String)> = vec![];
        for start in 1..=so_far.starts {
            let done = done(start);
            match all.last_mut() {
                Some((_, last, before)) if *before == done => *last = start,
                _ => all.push((start, start, done)),
            }
        }
        let lines = all.into_iter().map(|(first, last, done)| {
            let starts = match first == last {
                true => ordinal(first as u64),
                false => format!("{} to {}", ordinal(first as u64), ordinal(last as u64)),
            };
            format!("  {starts} start: {done}")
        });
        lines.collect::<Vec<_>>().join("\n")
    }
}

/// Whether this is the end of a transaction in which a function of the job can have worked, or of a function that has worked before it.
fn is_save(what: What) -> bool {
    use What::{Done, DoneInside, HowFar, Noted, Saved, Sent};
    [Saved, Sent, Done, DoneInside, Noted, HowFar].contains(&what)
}

/// Leaves some of those that are alike, spread over all of them, with the first and the last.
fn some_of_each(all: Vec<Trouble>) -> Vec<Trouble> {
    let mut alike: HashMap<_, Vec<usize>> = HashMap::new();
    for (n, Trouble { fault, at }) in all.iter().enumerate() {
        let kind = (*fault, at.when, at.act.what, at.act.without_numbers());
        alike.entry(kind).or_default().push(n);
    }
    let mut wanted = vec![false; all.len()];
    for group in alike.values() {
        let last = group.len() - 1;
        for n in 0..ALIKE {
            wanted[group[n * last / (ALIKE - 1)]] = true;
        }
    }
    let all = all.into_iter().zip(wanted);
    all.filter_map(|(trouble, wanted)| wanted.then_some(trouble))
        .collect()
}

impl fmt::Display for Trouble {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Moment {
            start,
            when,
            act,
            times,
            ..
        } = &self.at;
        let side = match when {
            When::Before => "before",
            _ => "after",
        };
        match (self.fault, when) {
            (Fault::Dies, When::Since) => {
                let wait = ordinal(*times);
                write!(f, "the process died while {}, ", act.goes_on())?;
                write!(f, "where it waited for the {wait} time")?;
            }
            (Fault::Dies, _) => write!(f, "the process died right {side} {act}")?,
            (Fault::Stops, _) => write!(f, "the process was asked to stop right {side} {act}")?,
            (Fault::Undoes, _) => {
                let place = act.place();
                write!(f, "the database undid the transaction of {place}, ")?;
                write!(f, "and the same process did it once more")?;
            }
        }
        if *when != When::Since && *times > 1 {
            write!(f, ", the {} time", ordinal(*times))?;
        }
        if *start > 1 {
            write!(f, ", in the {} start", ordinal(*start as u64))?;
        }
        Ok(())
    }
}
