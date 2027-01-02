//! Several starts want to be alone (R2). They stand still until they count as dead, are cut off, and somebody asks them to stop or begins
//! the run anew meanwhile.
//!
//! No two of them work at the same time, each one that works can be seen, and each that was asked to stop hears of it.

use crate::dice::Dice;
use crate::order::{Actor, Faults, World, play};
use crate::place::{Place, number, whole};
use batchwright::store::{Ending, RunQuery, RunState, Store};
use mongodb::bson::{Document, doc};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// How long a start counts as alive. Some of the cases wait for its end.
const LEASE: Duration = Duration::from_millis(400);

/// How often a start looks whether the other one is heard of again.
const LOOKS: usize = 200;

/// The starts that work.
#[derive(Default)]
struct Works {
    /// Each with its round.
    now: BTreeMap<i64, i64>,
    /// Those that stand still, so that nobody hears of them. They count as dead after a while.
    frozen: BTreeSet<i64>,
    /// How many have worked.
    count: usize,
    wrong: Option<String>,
}

struct Time<'a> {
    place: &'a Place,
    key: String,
    works: &'a Mutex<Works>,
    /// What can still happen: everybody waits for longer than a lease, somebody asks all to stop, one of those that work stands still
    /// for ever, and somebody else completes the round and begins the next one.
    waits: usize,
    stops: usize,
    freezes: usize,
    rounds: usize,
    /// The starts that were asked to stop, each with the round.
    asked: BTreeSet<(i64, i64)>,
    /// When those that work were heard of last, and whether that took so long once that they may count as dead.
    heard: Instant,
    was_held_up: bool,
}

impl Time<'_> {
    /// Those that work are heard of.
    async fn beat(&mut self) {
        let works: Vec<_> = {
            let works = self.works.lock().unwrap();
            let works = works
                .now
                .keys()
                .filter(|start| !works.frozen.contains(start));
            works.copied().collect()
        };
        for start in works {
            let beat = self.place.near.beat(start, LEASE, &[]).await;
            beat.expect("the server is there");
        }
        self.was_held_up |= self.heard.elapsed() > LEASE / 2;
        self.heard = Instant::now();
    }

    async fn ask_to_stop(&mut self) {
        // It fails if the run is not open.
        if self.place.near.stop("job", &self.key).await.is_err() {
            return;
        }
        let asked = self
            .place
            .rows("start", doc! { "stop": { "$exists": true } })
            .await;
        let asked = asked.iter().filter(|start| hears(start));
        let asked = asked.map(|start| (whole(start, "_id"), whole(start, "run")));
        self.asked.extend(asked);
    }

    async fn begin_next_round(&self) {
        let (near, start) = (&self.place.near, number());
        let opened = near
            .open("job", &self.key, &Value::Null, start, LEASE, false)
            .await;
        let opened = opened.expect("the server is there");
        if opened.state == RunState::Open {
            let completed = Ending::Completed(Value::Null);
            let finished = near.finish(opened.run, start, &completed, &[]).await;
            finished.expect("the server is there");
        }
        let again = near.again("job", &self.key).await;
        again.expect("the last round is completed");
    }
}

/// Whether a start was asked to stop in the round in which it is.
fn hears(start: &Document) -> bool {
    let run = Some(whole(start, "run"));
    let asked = start.get_array("stop");
    asked.is_ok_and(|asked| asked.iter().any(|asked| asked.as_i64() == run))
}

impl World for Time<'_> {
    async fn look(&mut self) -> Result<(), String> {
        let works = {
            let works = self.works.lock().unwrap();
            if let Some(wrong) = &works.wrong {
                return Err(wrong.clone());
            }
            works.now.clone()
        };
        for (start, run) in works {
            let row = self.place.rows("start", doc! { "_id": start }).await;
            let row = row.first().filter(|row| !row.contains_key("ended_at"));
            // It can have just ended.
            if !self.works.lock().unwrap().now.contains_key(&start) {
                continue;
            }
            let Some(row) = row else {
                return Err(format!("{start} works, and nobody can see it"));
            };
            if whole(row, "run") != run {
                return Err(format!(
                    "{start} works in {run}, and is written down for another round"
                ));
            }
            if self.asked.contains(&(start, run)) && !hears(row) {
                return Err(format!(
                    "{start} was asked to stop, and does not hear of it"
                ));
            }
        }
        self.beat().await;
        Ok(())
    }

    fn chance(&self) -> usize {
        match self.waits + self.stops + self.freezes + self.rounds {
            0 => 0,
            _ => 6,
        }
    }

    async fn happens(&mut self, dice: &mut Dice) {
        match dice.roll(0, 4) {
            0 | 1 if self.waits > 0 => {
                self.waits -= 1;
                let since = Instant::now();
                while since.elapsed() < LEASE + Duration::from_millis(40) {
                    self.beat().await;
                    sleep(LEASE / 10).await;
                }
            }
            2 if self.stops > 0 => {
                self.stops -= 1;
                self.ask_to_stop().await;
            }
            3 if self.freezes > 0 => {
                let mut works = self.works.lock().unwrap();
                if let Some(one) = works.now.keys().next().copied() {
                    works.frozen.insert(one);
                    self.freezes -= 1;
                }
            }
            4 if self.rounds > 0 => {
                self.rounds -= 1;
                self.begin_next_round().await;
            }
            _ => {}
        }
    }

    async fn restored(&mut self) {
        self.beat().await;
    }
}

/// Plays a case. Returns what kind of case it was.
pub async fn case(place: &Place, seed: u64, dice: &mut Dice) -> Result<String, String> {
    let key = seed.to_string();
    let works = Arc::<Mutex<Works>>::default();
    let count = dice.roll(2, 3);
    let actor = |me| -> Actor {
        let (key, works) = (key.clone(), Arc::clone(&works));
        Box::pin(async move { start(place, me, &key, &works).await })
    };
    let actors = (0..count).map(actor).collect();
    let mut world = Time {
        place,
        key: key.clone(),
        works: &works,
        waits: dice.roll(0, 2),
        stops: dice.roll(0, 1),
        freezes: dice.roll(0, 1),
        rounds: usize::from(dice.percent(40)),
        asked: BTreeSet::new(),
        heard: Instant::now(),
        was_held_up: false,
    };
    let is_calm = world.waits + world.rounds == 0;
    let faults = Faults::new(dice, 1, 30);
    let order = match play(place, dice, faults, actors, &mut world).await {
        // The computer has too much to do, and one that works can count as dead then.
        Err(_) if world.was_held_up => return Ok("held up for too long to say".into()),
        order => order?,
    };
    let worked = works.lock().unwrap().count;
    if worked == 0 && is_calm && !order.has_deaths {
        return Err(format!(
            "all of them were refused. The order was:{}",
            order.text
        ));
    }
    Ok(format!("{count} starts, {worked} worked"))
}

/// A start that wants to be alone. It does what the engine does then.
async fn start(place: &Place, me: usize, key: &str, works: &Mutex<Works>) -> Result<(), String> {
    let (process, start) = (&place.all[me], number());
    let mut heard = None;
    for _ in 0..LOOKS {
        let open = async || {
            let store = &process.store;
            store
                .open("job", key, &Value::Null, start, LEASE, true)
                .await
        };
        let opened = process.door.insist(open).await;
        if matches!(opened.state, RunState::Completed(_)) {
            return Ok(());
        }
        let run = opened.run;
        let Some(other) = opened.other else {
            {
                let mut works = works.lock().unwrap();
                let alive =
                    |(other, its): &(&i64, &i64)| **its == run && !works.frozen.contains(other);
                if let Some((other, _)) = works.now.iter().find(alive) {
                    works.wrong = Some(format!("{start} works, and {other} does as well"));
                }
                works.now.insert(start, run);
                works.count += 1;
            }
            // Some of its work, which is one request here.
            let query = RunQuery::new().job("job");
            let _ = process.door.call(process.store.runs(&query)).await;
            // It does not work any more once it says so.
            works.lock().unwrap().now.remove(&start);
            let finish = async || {
                let store = &process.store;
                store.finish(run, start, &Ending::Stopped(None), &[]).await
            };
            process.door.insist(finish).await;
            return Ok(());
        };
        if heard.is_some_and(|heard| other.heard > heard) {
            // The other one is alive.
            return Ok(());
        }
        heard = heard.max(Some(other.heard));
        sleep(Duration::from_millis(10)).await;
    }
    Err(format!(
        "{start} waits for ever, and has heard of the other one {heard:?}"
    ))
}
