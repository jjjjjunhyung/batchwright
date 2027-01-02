//! Lets one request after the other through, in an order that the seed decides.

use crate::dice::Dice;
use crate::door::{Door, Fate};
use crate::place::Place;
use futures_util::future::{join_all, pending};
use std::pin::Pin;
use std::sync::Mutex;
use tokio::sync::Notify;

/// After so many decisions a case has to be over.
const DECISIONS: usize = 10_000;

/// What a process does, from its first request to its end. An error says what is wrong.
pub type Actor<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;

/// What happens beside the requests.
pub trait World {
    /// Looks after each request whether something is wrong.
    async fn look(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Whether there is something that could happen, and how often of a hundred times it does.
    fn chance(&self) -> usize {
        0
    }

    async fn happens(&mut self, _: &mut Dice) {}

    /// A failover has taken something back.
    async fn restored(&mut self) {}
}

/// Nothing happens.
pub struct Nothing;

impl World for Nothing {}

/// What goes wrong in a case.
pub struct Faults {
    /// How many requests get lost, do not arrive or arrive late.
    pub requests: usize,
    /// Whether a process can die at one of them.
    pub dies: bool,
}

impl Faults {
    pub fn new(dice: &mut Dice, requests: usize, dies: usize) -> Self {
        Faults {
            requests: dice.roll(0, requests),
            dies: dice.percent(dies),
        }
    }
}

/// An order that was played.
#[derive(Default)]
pub struct Order {
    /// Whose request it was each time, and what else has happened.
    pub text: String,
    pub has_faults: bool,
    pub has_deaths: bool,
}

/// Lets each of the actors work through a door of its own, until all of them are at their ends. If something is wrong, this says
/// what, and in which order the requests came.
pub async fn play(
    place: &Place,
    dice: &mut Dice,
    faults: Faults,
    actors: Vec<Actor<'_>>,
    world: &mut impl World,
) -> Result<Order, String> {
    for process in &place.all {
        // An answer of the last case can still be on its way.
        process.door.carried_out().await?;
        process.door.clear();
    }
    let count = actors.len();
    let (ends, kill): (Vec<_>, Vec<_>) = (0..count)
        .map(|_| (Mutex::new(None), Notify::new()))
        .unzip();
    let running = actors.into_iter().enumerate().map(|(me, actor)| {
        let (end, kill, door) = (&ends[me], &kill[me], &place.all[me].door);
        async move {
            *end.lock().unwrap() = tokio::select! {
                end = actor => end.err(),
                () = kill.notified() => None,
            };
            door.ends();
        }
    });
    let mut order = Order::default();
    let decide = async {
        let mut game = Game {
            place,
            dice,
            faults,
            kill: &kill,
            order: &mut order,
        };
        for _ in 0..DECISIONS {
            for process in &place.all[..count] {
                process.door.quiet().await?;
            }
            world.look().await?;
            for (me, end) in ends.iter().enumerate() {
                if let Some(wrong) = end.lock().unwrap().take() {
                    return Err(format!("{me}: {wrong}"));
                }
            }
            let is_open = |me: &usize| !place.all[*me].door.has_ended();
            let open: Vec<_> = (0..count).filter(is_open).collect();
            if open.is_empty() {
                return Ok(());
            }
            game.next(&open, world).await?;
        }
        Err("it comes to no end".into())
    };
    let end = tokio::select! {
        end = decide => end,
        // They are only watched here. Who has ended says so at its door.
        () = async { join_all(running).await; pending().await } => unreachable!(),
    };
    place.cluster.settle();
    let text = &order.text;
    end.map_err(|wrong: String| format!("{wrong}. The order was:{text}"))?;
    Ok(order)
}

struct Game<'a> {
    place: &'a Place,
    dice: &'a mut Dice,
    faults: Faults,
    /// Tells a process to die.
    kill: &'a [Notify],
    order: &'a mut Order,
}

impl Game<'_> {
    fn note(&mut self, what: &str) {
        self.order.text += " ";
        self.order.text += what;
    }

    /// Something happens to the members of the cluster, or beside the requests, or one of these processes goes on.
    async fn next(&mut self, open: &[usize], world: &mut impl World) -> Result<(), String> {
        let cluster = &self.place.cluster;
        if cluster.is_due(self.dice) {
            let (what, is_back) = cluster.happens(self.dice, &self.place.all).await;
            self.note(&format!("[{what}]"));
            if is_back {
                world.restored().await;
            }
            return Ok(());
        }
        if self.dice.percent(world.chance()) {
            cluster.settle();
            self.note("[beside]");
            world.happens(self.dice).await;
            return Ok(());
        }
        // Often the same one for a while, so that the others stand still.
        let me = *self.dice.one_of(open);
        let times = match self.dice.percent(30) {
            true => self.dice.roll(1, 11),
            false => 1,
        };
        for _ in 0..times {
            if !self.request(me).await? {
                break;
            }
            world.look().await?;
        }
        Ok(())
    }

    /// Decides about one request of a process. Returns whether this process can go on with another one.
    async fn request(&mut self, me: usize) -> Result<bool, String> {
        let all = self.place.all.iter().map(|process| &*process.door);
        let late = all.clone().find(|door| door.has_late());
        if let Some(late) = late.filter(|_| self.dice.percent(8)) {
            late.let_late_go();
            self.note("late");
            return Ok(false);
        }
        let door: &Door = &self.place.all[me].door;
        let waiting = door.waiting();
        if waiting == 0 {
            return Ok(false);
        }
        let which = self.dice.roll(0, waiting - 1);
        let fate = match self.faults.requests > 0 && self.dice.percent(4) {
            true => *self
                .dice
                .one_of(&[Fate::Lose, Fate::Cut, Fate::Late, Fate::Late]),
            false => Fate::Pass,
        };
        door.decide(which, fate);
        if fate == Fate::Pass {
            self.note(&me.to_string());
            door.quiet().await?;
            return Ok(!door.has_ended());
        }
        self.note(&format!("{me}:{fate:?}"));
        self.order.has_faults = true;
        self.faults.requests -= 1;
        door.carried_out().await?;
        if self.faults.dies && !self.order.has_deaths && self.dice.percent(50) {
            self.note("dies");
            self.order.has_deaths = true;
            self.kill[me].notify_one();
        } else {
            door.cut_call();
        }
        Ok(false)
    }
}
