//! Several begin a run anew, while others start, complete, give up and delete its rounds (R5).
//!
//! Never more than one round is open, no call begins more than one, and nobody can save anything in a round that was given up before the
//! next one began.

use crate::cluster::Mode;
use crate::dice::Dice;
use crate::order::{Actor, Faults, World, play};
use crate::place::{Place, number, text, whole};
use batchwright::store::{Ending, RunQuery, RunState, StepId, Store};
use mongodb::bson::{Document, doc};
use serde_json::Value;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

const LEASE: Duration = Duration::from_secs(60);

/// How many processes there are: first those that begin the run anew, and then those that start.
const PROCESSES: usize = 4;

/// The rounds of the run as they are now, the first one first.
async fn rounds(place: &Place, key: &str) -> Vec<Document> {
    let mut rounds = place.rows("run", doc! { "key": key }).await;
    rounds.sort_by_key(|round| whole(round, "round"));
    rounds
}

fn is(round: &Document, state: &str) -> bool {
    text(round, "state") == state
}

/// The numbers of the rounds that are open.
fn open(rounds: &[Document]) -> Vec<i64> {
    let open = rounds.iter().filter(|round| is(round, "open"));
    open.map(|round| whole(round, "_id")).collect()
}

/// Whether somebody can still save in a round.
async fn has_owner(place: &Place, round: &Document) -> bool {
    let owned = doc! { "run": whole(round, "_id"), "owner": { "$ne": 0_i64 }, "done": false };
    !place.rows("part", owned).await.is_empty()
}

struct Rounds<'a> {
    place: &'a Place,
    key: String,
    /// How many rounds can still be deleted.
    deletes: usize,
    has_deleted: bool,
    /// All rounds that were open at some time.
    begun: BTreeSet<i64>,
    /// How many calls there were that can begin one.
    calls: &'a AtomicUsize,
}

impl World for Rounds<'_> {
    async fn look(&mut self) -> Result<(), String> {
        // What is not sure yet can be another one after a failover.
        if self.place.cluster.mode() == Mode::Lagging {
            return Ok(());
        }
        let rounds = rounds(self.place, &self.key).await;
        if open(&rounds).len() > 1 {
            return Err("two rounds are open".into());
        }
        let last = rounds.last().filter(|round| is(round, "open"));
        self.begun.extend(last.map(|round| whole(round, "_id")));
        let (calls, begun) = (self.calls.load(SeqCst), self.begun.len());
        match begun > calls {
            true => Err(format!("{calls} calls have begun {begun} rounds")),
            false => Ok(()),
        }
    }

    fn chance(&self) -> usize {
        if self.deletes > 0 { 5 } else { 0 }
    }

    async fn happens(&mut self, dice: &mut Dice) {
        let rounds = rounds(self.place, &self.key).await;
        let over: Vec<_> = rounds
            .iter()
            .filter(|round| is(round, "completed"))
            .collect();
        if over.is_empty() {
            return;
        }
        self.deletes -= 1;
        self.has_deleted = true;
        if dice.percent(50) {
            let deleted = self.place.near.delete(Duration::ZERO).await;
            deleted.expect("the server is there");
        } else {
            let one = whole(over[dice.roll(0, over.len() - 1)], "_id");
            self.place.take_away("run", doc! { "_id": one }).await;
        }
    }
}

/// Plays a case. Returns what kind of case it was.
pub async fn case(place: &Place, seed: u64, dice: &mut Dice) -> Result<String, String> {
    let (key, near) = (seed.to_string(), &place.near);
    let start = number();
    let completed = Ending::Completed(Value::Null);
    let begun = async {
        let opened = near.open("job", &key, &Value::Null, start, LEASE, false);
        let run = opened.await?.run;
        near.finish(run, start, &completed, &[]).await
    };
    begun.await.map_err(|e| e.to_string())?;

    let callers = dice.roll(1, 2);
    let gives_up = dice.percent(50);
    let (calls, told) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (calls, told) = (&calls, &told);
    let actor = |me| -> Actor {
        let one = One {
            place,
            key: &key,
            me,
            calls,
        };
        match me < callers {
            true => Box::pin(async move { one.begin_anew(told).await }),
            false => Box::pin(async move { one.start(gives_up && me == PROCESSES - 1).await }),
        }
    };
    let actors = (0..PROCESSES).map(actor).collect();
    let mut world = Rounds {
        place,
        key: key.clone(),
        deletes: dice.roll(0, 2),
        has_deleted: false,
        begun: BTreeSet::new(),
        calls,
    };
    let faults = Faults::new(dice, 2, 0);
    let order = play(place, dice, faults, actors, &mut world).await?;
    let wrong = |what: String| format!("{what}. The order was:{}", order.text);

    let (told, begun) = (told.load(SeqCst), world.begun.len());
    if told > begun {
        let what = format!("{told} calls say that they have begun a round, and there were {begun}");
        return Err(wrong(what));
    }
    let left = rounds(place, &key).await;
    let is_behind = left.iter().rev().skip(1).any(|round| is(round, "open"));
    if is_behind && !order.has_faults && !world.has_deleted {
        return Err(wrong(format!(
            "a round is open that nobody comes to: {left:?}"
        )));
    }
    // Whatever is left behind otherwise, the next call and the next start see to it.
    if !left.is_empty() {
        // It fails if the last round is open.
        let _ = near.again("job", &key).await;
    }
    let opened = near.open("job", &key, &Value::Null, number(), LEASE, false);
    let opened = opened.await.map_err(|e| wrong(e.to_string()))?;
    let rounds = rounds(place, &key).await;
    let last = rounds.last().filter(|round| is(round, "open"));
    if last.map(|round| whole(round, "_id")) != Some(opened.run) || open(&rounds).len() > 1 {
        let what = format!(
            "the next start works in {}, and there are {rounds:?}",
            opened.run
        );
        return Err(wrong(what));
    }
    Ok(format!("{callers} calls, {begun} rounds"))
}

/// One of the processes.
struct One<'a> {
    place: &'a Place,
    key: &'a str,
    me: usize,
    calls: &'a AtomicUsize,
}

impl One<'_> {
    async fn begin_anew(&self, told: &AtomicUsize) -> Result<(), String> {
        let process = &self.place.all[self.me];
        self.calls.fetch_add(1, SeqCst);
        let again = process.store.again("job", self.key);
        // Without an answer nobody knows whether it has begun one.
        let Some(Ok(())) = process.door.call(again).await else {
            return Ok(());
        };
        told.fetch_add(1, SeqCst);
        let rounds = rounds(self.place, self.key).await;
        let Some(new) = rounds.iter().find(|round| is(round, "open")) else {
            return Ok(());
        };
        self.nobody_saves_before(&rounds, new).await
    }

    /// Nobody can save any more in a round that was given up before this one was begun.
    async fn nobody_saves_before(&self, rounds: &[Document], new: &Document) -> Result<(), String> {
        let new = whole(new, "round");
        for round in rounds.iter().filter(|round| whole(round, "round") < new) {
            if is(round, "abandoned") && has_owner(self.place, round).await {
                return Err(format!(
                    "round {new} has begun, and somebody can save in {round}"
                ));
            }
        }
        Ok(())
    }

    /// A process that starts, and completes the run or is there when somebody gives it up.
    async fn start(&self, gives_up: bool) -> Result<(), String> {
        let (place, key, start) = (self.place, self.key, number());
        let process = &place.all[self.me];
        // If there is no run any more, it makes one. That is a round as well.
        self.calls.fetch_add(1, SeqCst);
        // So that it has a turn of its own, and others can come between this and the next request.
        let query = RunQuery::new().job("none");
        process
            .door
            .insist(async || process.store.runs(&query).await)
            .await;
        // What is open for sure before that.
        let before = match place.cluster.mode() {
            Mode::Lagging => vec![],
            _ => open(&rounds(place, key).await),
        };
        let opened = async || {
            let store = &process.store;
            store
                .open("job", key, &Value::Null, start, LEASE, false)
                .await
        };
        let opened = process.door.insist(opened).await;
        let rounds = rounds(place, key).await;
        if opened.state != RunState::Open {
            let after = open(&rounds);
            return match before.iter().any(|round| after.contains(round)) {
                true => Err(format!(
                    "a start finds {:?}, and another round was open all the time",
                    opened.state
                )),
                false => Ok(()),
            };
        }
        if let Some(mine) = rounds
            .iter()
            .find(|round| whole(round, "_id") == opened.run)
        {
            self.nobody_saves_before(&rounds, mine).await?;
        }
        if gives_up {
            // It has a part, and an operator gives the run up. That can be cut off at any request.
            let at = StepId {
                run: opened.run,
                step: "step".into(),
            };
            place.cluster.settle();
            // Both fail if the round is over by now.
            let _ = place
                .near
                .split(&at, start, &[Value::Null], None, &[], &[])
                .await;
            let _ = place.near.take(&at, start, number(), LEASE, &[], &[]).await;
            let _ = process.door.call(process.store.abandon("job", key)).await;
            return Ok(());
        }
        let completed = Ending::Completed(Value::Null);
        let finish = process.store.finish(opened.run, start, &completed, &[]);
        let _ = process.door.call(finish).await;
        Ok(())
    }
}
