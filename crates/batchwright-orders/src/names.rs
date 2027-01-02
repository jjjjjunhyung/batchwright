//! Several versions of a program come to a step that each of them calls by another name (R8). Somebody completes the run meanwhile (R4).
//!
//! It has to be the same step for all of them, and its work is done once. A run is only completed if everything is done that was
//! begun before.

use crate::dice::Dice;
use crate::order::{Actor, Faults, Nothing, play};
use crate::place::{Place, number, text};
use batchwright::store::{Ending, Finished, Save, StepId, Store, Take};
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;
use tokio::time::sleep;

const LEASE: Duration = Duration::from_secs(60);

/// How long a part belongs to whoever takes it. So whoever comes after somebody who has died does not wait for long.
const LEASE_OF_PART: Duration = Duration::from_millis(400);

/// What a version of the program calls the step, and what it was called before, as far as it knows.
type Version = (&'static str, &'static [&'static str]);

const SETS: [&[Version]; 9] = [
    &[("a", &["b"]), ("b", &["a"])],
    &[("a", &["x", "y"]), ("b", &["y", "x"])],
    &[("a", &["b"]), ("b", &["a"]), ("a", &["b"])],
    &[("a", &["b"]), ("b", &["a"]), ("c", &["a", "b"])],
    &[("a", &["b"]), ("b", &["c"]), ("c", &["a"])],
    &[("c", &["b"]), ("b", &["a"]), ("a", &["c"])],
    &[("a", &["x", "y"]), ("b", &["y", "x"]), ("c", &["x", "y"])],
    &[("a", &["x"]), ("b", &["x", "a"]), ("x", &[])],
    &[("a", &["d"]), ("b", &["a", "d"]), ("d", &["b", "a"])],
];

/// What a process knows about the step at its end. Each of them has the name of the step but the last three.
#[derive(Debug, Clone, PartialEq)]
enum End {
    Worked(String),
    /// Somebody else has done it.
    Done(String),
    /// It is another step for this version.
    Changed(String),
    Failed(String),
    /// The run is over.
    Closed,
    /// It has completed the run.
    Completed,
    /// It could not complete the run, because there was something to do.
    Left,
}

/// What happened in a case, in the order of a clock that goes on with each entry.
#[derive(Default)]
struct Story {
    clock: AtomicUsize,
    /// When each name was split, at the latest.
    split: Mutex<BTreeMap<String, usize>>,
    /// Since when the call was under way that has completed the run.
    completed: AtomicUsize,
    /// Who has worked, under which name, and with the split of which one.
    worked: Mutex<Vec<(usize, String, Value)>>,
    ends: Mutex<Vec<End>>,
}

impl Story {
    fn now(&self) -> usize {
        self.clock.fetch_add(1, SeqCst)
    }

    fn ends(&self, end: End) {
        self.ends.lock().unwrap().push(end);
    }
}

/// Plays a case. Returns what kind of case it was.
pub async fn case(place: &Place, seed: u64, dice: &mut Dice) -> Result<String, String> {
    let set = *dice.one_of(&SETS);
    let key = seed.to_string();
    // One of them has the step fail.
    let fails = dice.percent(20).then(|| dice.roll(0, set.len() - 1));
    let completes = dice.percent(50);
    let starts: Vec<_> = (0..=set.len()).map(|_| number()).collect();
    let mut run = 0;
    for start in &starts {
        let opened = place
            .near
            .open("job", &key, &Value::Null, *start, LEASE, false);
        run = opened.await.map_err(|e| e.to_string())?.run;
    }

    let story = Story::default();
    let program = |(me, version): (usize, &Version)| -> Actor {
        let program = Program {
            place,
            story: &story,
            run,
            start: starts[me],
            me,
            version: *version,
        };
        Box::pin(async move {
            let end = match fails == Some(me) {
                true => program.fail().await,
                false => program.work().await?,
            };
            program.story.ends(end);
            Ok(())
        })
    };
    let mut actors: Vec<_> = set.iter().enumerate().map(program).collect();
    if completes {
        let (me, start) = (set.len(), starts[set.len()]);
        actors.push(Box::pin(complete(place, &story, me, run, start)));
    }
    let faults = Faults::new(dice, 2, 30);
    let order = play(place, dice, faults, actors, &mut Nothing).await;
    let wrong = |what: String| format!("{what}. The versions are {set:?}, and {fails:?} fails");
    let order = order.map_err(wrong)?;

    let ends = story.ends.lock().unwrap().clone();
    let worked = story.worked.lock().unwrap().clone();
    let is_over = ends.contains(&End::Completed);
    let left = match is_over {
        true => undone(place, run, &story).await,
        false => None,
    };
    let what = left.or_else(|| wrong_ends(&ends, &worked, order.has_deaths));
    if let Some(what) = what {
        let what = format!("{what}: {worked:?}, {ends:?}. The order was:{}", order.text);
        return Err(wrong(what));
    }
    let how = match (is_over, worked.len()) {
        (true, _) => "completed",
        (false, 1) => "worked",
        _ => "not done",
    };
    Ok(format!("{} versions, {how}", set.len()))
}

/// Somebody completes the run, and tries that again if there is something left to do.
async fn complete(
    place: &Place,
    story: &Story,
    me: usize,
    run: i64,
    start: i64,
) -> Result<(), String> {
    let process = &place.all[me];
    let completed = Ending::Completed(Value::Null);
    let mut tries = 0;
    loop {
        let since = story.now();
        let finish = process.store.finish(run, start, &completed, &[]);
        // After an error, and if it was cut off, nobody knows whether that has completed it.
        let Some(Ok(finished)) = process.door.call(finish).await else {
            continue;
        };
        if matches!(finished, Finished::Completed(_)) {
            story.completed.store(since, SeqCst);
            story.ends(End::Completed);
            return Ok(());
        }
        tries += 1;
        if tries == 8 {
            story.ends(End::Left);
            return Ok(());
        }
    }
}

/// What is wrong with a step that was split before the run was completed. It has to be done.
async fn undone(place: &Place, run: i64, story: &Story) -> Option<String> {
    let rows = place.rows("step", doc! { "run": run }).await;
    let completed = story.completed.load(SeqCst);
    let split = story.split.lock().unwrap().clone();
    for (name, since) in split.iter().filter(|(_, since)| **since < completed) {
        // It can have become another name for the step.
        let mut its = name.as_str();
        let step = loop {
            let step = rows.iter().find(|row| text(row, "step") == its);
            match step.map(|step| step.get_str("renamed_to")) {
                Some(Ok(other)) => its = other,
                _ => break step,
            }
        };
        let open = doc! { "run": run, "step": its, "done": false };
        let is_done = match step {
            None => false,
            Some(step) if step.contains_key("failure") => true,
            Some(step) => {
                step.get_bool("ready") == Ok(true) && place.rows("part", open).await.is_empty()
            }
        };
        if !is_done {
            return Some(format!(
                "the run was completed at {completed}, and `{name}` is not done, which was split at {since}. The steps are {rows:?}"
            ));
        }
    }
    None
}

/// The work has to be done once, for a step that all of them know by the same name.
fn wrong_ends(ends: &[End], worked: &[(usize, String, Value)], has_deaths: bool) -> Option<String> {
    let has_failed = ends.iter().any(|end| matches!(end, End::Failed(_)));
    let is_right = match (worked.len(), has_failed) {
        // Once it has failed nobody works on it, unless somebody had it before that.
        (1, false) | (0, true) => true,
        (0, false) => has_deaths || ends.contains(&End::Closed),
        _ => false,
    };
    if !is_right {
        return Some("the work was not done once".into());
    }
    if worked.iter().any(|(_, step, input)| input != &json!(step)) {
        return Some("the split is that of another step".into());
    }
    let name = |end: &End| match end {
        End::Worked(name) | End::Done(name) | End::Changed(name) | End::Failed(name) => {
            Some(name.clone())
        }
        End::Closed | End::Completed | End::Left => None,
    };
    let names: BTreeSet<_> = ends.iter().filter_map(name).collect();
    (names.len() > 1).then(|| format!("there are several steps, {names:?}"))
}

/// A process with a version of the program. It does what the engine does when it comes to the step.
struct Program<'a> {
    place: &'a Place,
    story: &'a Story,
    run: i64,
    start: i64,
    me: usize,
    version: Version,
}

impl Program<'_> {
    fn at(&self, name: &str) -> StepId {
        StepId {
            run: self.run,
            step: name.into(),
        }
    }

    /// The job goes on without the step.
    async fn fail(&self) -> End {
        let process = &self.place.all[self.me];
        let (name, formerly) = self.version;
        let at = self.at(name);
        let names: Vec<String> = formerly.iter().copied().map(Into::into).collect();
        let fail = async || {
            let store = &process.store;
            store.fail(&at, self.start, "it is broken", &names).await
        };
        process.door.insist(fail).await;
        let done = process.door.insist(async || process.store.done(&at).await);
        match done.await {
            Some(done) if done.renamed_to.is_some() => {
                End::Changed(done.renamed_to.expect("it was just there"))
            }
            Some(done) if done.failure.is_some() => End::Failed(name.into()),
            Some(_) => End::Done(name.into()),
            None => End::Closed,
        }
    }

    /// The name that the run knows the step by, if it knows one of them.
    async fn known(&self, name: &str, others: &[String]) -> Result<Option<String>, End> {
        let process = &self.place.all[self.me];
        let unfinished = async || process.store.unfinished(self.run, "", &[]).await;
        let open = process.door.insist(unfinished).await;
        let mut names = vec![name.to_owned()];
        names.extend_from_slice(others);
        for other in &names {
            if open.iter().any(|step| step.step == *other) {
                return Ok(Some(other.clone()));
            }
            let at = self.at(other);
            let done = process.door.insist(async || process.store.done(&at).await);
            match done.await.map(|done| done.renamed_to) {
                None => {}
                Some(None) => return Ok(Some(other.clone())),
                Some(Some(its)) if names.contains(&its) => {}
                Some(Some(its)) => return Err(End::Changed(its)),
            }
        }
        Ok(None)
    }

    async fn work(&self) -> Result<End, String> {
        let process = &self.place.all[self.me];
        let (name, formerly) = self.version;
        let mut name = name.to_owned();
        let mut others: Vec<String> = formerly.iter().copied().map(Into::into).collect();
        loop {
            if !others.is_empty() {
                match self.known(&name, &others).await {
                    Ok(Some(its)) if its != name => (name, others) = (its, vec![]),
                    Ok(_) => {}
                    Err(end) => return Ok(end),
                }
            }
            let at = self.at(&name);
            // Whoever asks again does so for the same owner.
            let owner = number();
            let take = async || {
                let store = &process.store;
                let take = store.take(&at, self.start, owner, LEASE_OF_PART, &[], &[]);
                take.await
            };
            match process.door.insist(take).await {
                Take::Part(claim) => {
                    // If this has taken longer than its lease, somebody else can have the part by now.
                    self.place.cluster.settle();
                    let near = &self.place.near;
                    let Ok(tx) = near.begin(&claim).await else {
                        continue;
                    };
                    let worked = (self.me, name.clone(), claim.input.clone());
                    self.story.worked.lock().unwrap().push(worked);
                    let save = Save {
                        seq: claim.seq + 1,
                        done: true,
                        ..Save::default()
                    };
                    let saved = near.commit(tx, &claim, &save).await;
                    saved.map_err(|e| format!("it has the part and cannot save: {e:?}"))?;
                    return Ok(End::Worked(name));
                }
                Take::Done(done) => match done.renamed_to {
                    Some(its) if !others.contains(&its) => return Ok(End::Changed(its)),
                    Some(_) => {}
                    None if done.failure.is_some() => return Ok(End::Failed(name)),
                    None => return Ok(End::Done(name)),
                },
                Take::NotSplit => self.split(&name, &others).await,
                Take::Wait => sleep(Duration::from_millis(1)).await,
                Take::Closed => return Ok(End::Closed),
                other => return Err(format!("`take` says {other:?}")),
            }
        }
    }

    /// Each name has a split of its own.
    async fn split(&self, name: &str, others: &[String]) {
        let process = &self.place.all[self.me];
        let (at, input) = (self.at(name), [json!(name)]);
        let split = async || {
            let store = &process.store;
            let split = store.split(&at, self.start, &input, None, &[], others);
            split.await
        };
        process.door.insist(split).await;
        // If the run is over by now, it can have been completed before that.
        let open = doc! { "_id": self.run, "state": "open" };
        let is_open = !self.place.rows("run", open).await.is_empty();
        // Or somebody else had split it already, and then that one's split counts.
        let mine: Document = doc! { "run": self.run, "step": name, "start": self.start };
        if is_open && !self.place.rows("step", mine).await.is_empty() {
            let mut split = self.story.split.lock().unwrap();
            split.entry(name.into()).or_insert_with(|| self.story.now());
        }
    }
}
