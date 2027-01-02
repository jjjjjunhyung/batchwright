//! Lets a single server behave like a replica set whose members are behind.
//!
//! What is written is there at once, and a request that asks for no more gets to see it. But for a while most members do not have it. A
//! read that wants what is sure (`majority`) then sees an older state, which is a copy in another database, and a write that wants to
//! be sure gets no answer yet. After that the members either get it, or a failover takes it back. Then the older state is the new one.
//!
//! A new primary may not know for a while how much of what it has is sure. It shows an even older state then, unless it is asked for
//! what was there at a certain time.

use crate::dice::Dice;
use crate::door::{Door, Process};
use futures_util::TryStreamExt;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

/// The collections that a failover can take something from.
const ROWS: [&str; 6] = ["run", "start", "step", "lease", "part", "reject"];

/// What becomes of a request: how often something happens to the members, of a hundred requests.
const OFTEN: usize = 12;
/// The same while somebody waits for an answer.
const OFTEN_IF_ONE_WAITS: usize = 15;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Mode {
    /// Everything is sure, and the primary knows it.
    Normal,
    /// Most members do not have what has come since this began.
    Lagging,
    /// The primary is new, and does not know that what has come since then is sure.
    Behind,
}

pub struct Cluster {
    /// Without this it is a server that is alone, as it really is.
    pub is_on: bool,
    client: Client,
    /// The database. Those with the older states are called the same, but for the first letter.
    name: String,
    mode: Mutex<Mode>,
    /// The writes that wait for most members, with the door that they have come through.
    held: Mutex<Vec<(Arc<Door>, oneshot::Sender<bool>)>>,
    /// Whether there is a state from before the last one.
    has_past: AtomicBool,
}

/// An older state.
#[derive(Debug, Clone, Copy)]
enum Older {
    /// From the moment since when the members do not get anything.
    Old,
    /// From before that. A new primary is sure of this one only.
    Past,
}

impl Cluster {
    pub fn new(client: Client, name: &str, is_on: bool) -> Self {
        Cluster {
            is_on,
            client,
            name: name.into(),
            mode: Mutex::new(Mode::Normal),
            held: Mutex::default(),
            has_past: AtomicBool::new(false),
        }
    }

    pub fn mode(&self) -> Mode {
        *self.mode.lock().unwrap()
    }

    fn set(&self, mode: Mode) {
        *self.mode.lock().unwrap() = mode;
    }

    /// The database with an older state.
    fn older(&self, which: Older) -> String {
        let letter = match which {
            Older::Old => 'o',
            Older::Past => 'p',
        };
        format!("{letter}{}", &self.name[1..])
    }

    /// All databases that this uses.
    pub fn databases(&self) -> Vec<String> {
        let older = [Older::Old, Older::Past].map(|which| self.older(which));
        [vec![self.name.clone()], older.to_vec()].concat()
    }

    async fn copy(&self, from: &str, to: &str) {
        for name in ROWS {
            let rows = |database: &str| {
                let database = self.client.database(database);
                database.collection::<Document>(&format!("batchwright_{name}"))
            };
            let found = rows(from).find(doc! {}).await.expect("the server is there");
            let all: Vec<_> = found.try_collect().await.expect("the server is there");
            let to = rows(to);
            to.delete_many(doc! {}).await.expect("the server is there");
            if !all.is_empty() {
                to.insert_many(all).await.expect("the server is there");
            }
        }
    }

    /// Forgets everything that an earlier case has left.
    pub async fn clear(&self) {
        self.set(Mode::Normal);
        self.has_past.store(false, SeqCst);
        self.held.lock().unwrap().clear();
        for name in ROWS {
            let rows = self.client.database(&self.name);
            let rows = rows.collection::<Document>(&format!("batchwright_{name}"));
            let gone = rows.delete_many(doc! {}).await;
            gone.expect("the server is there");
        }
    }

    /// Those who wait for most members hear what has become of it.
    fn tell(&self, is_sure: bool) {
        for (door, tell) in self.held.lock().unwrap().drain(..) {
            door.goes_on(tell, is_sure);
        }
    }

    /// Everything that is there is sure, and the primary knows it.
    pub fn settle(&self) {
        self.set(Mode::Normal);
        self.tell(true);
    }

    /// Whether something happens to the members now.
    pub fn is_due(&self, dice: &mut Dice) -> bool {
        let one_waits = !self.held.lock().unwrap().is_empty();
        self.is_on
            && dice.percent(match one_waits {
                true => OFTEN_IF_ONE_WAITS,
                false => OFTEN,
            })
    }

    /// Something happens to the members. Returns what, and whether something was taken back.
    pub async fn happens(&self, dice: &mut Dice, all: &[Process]) -> (&'static str, bool) {
        // What was on its way to the last primary does not arrive.
        let nothing_is_late = || all.iter().for_each(|process| process.door.forget_late());
        match (self.mode(), dice.roll(0, 2)) {
            (Mode::Normal, 0) => {
                self.copy(&self.name, &self.older(Older::Past)).await;
                self.has_past.store(true, SeqCst);
                ("past", false)
            }
            (Mode::Normal, 1) => {
                self.copy(&self.name, &self.older(Older::Old)).await;
                self.set(Mode::Lagging);
                ("lags", false)
            }
            (Mode::Normal, _) if self.has_past.load(SeqCst) => {
                nothing_is_late();
                self.set(Mode::Behind);
                ("another primary", false)
            }
            (Mode::Normal, _) => ("nothing", false),
            (Mode::Lagging, 0 | 1) => {
                self.settle();
                ("sure", false)
            }
            (Mode::Lagging, _) => {
                nothing_is_late();
                self.copy(&self.older(Older::Old), &self.name).await;
                let is_behind = self.has_past.load(SeqCst) && dice.percent(60);
                self.set(match is_behind {
                    true => Mode::Behind,
                    false => Mode::Normal,
                });
                self.tell(false);
                ("failover", true)
            }
            (Mode::Behind, _) => {
                self.set(Mode::Normal);
                ("knows", false)
            }
        }
    }

    /// Lets a request see what it would see in such a replica set. Returns whether its answer has to wait for most members, and then
    /// [`hold`](Self::hold) is for it.
    pub fn takes(&self, request: &mut [u8]) -> bool {
        if !self.is_on {
            return false;
        }
        let mode = self.mode();
        // These are fields of BSON: the name, the type of a text before it, the length of the text, and the text.
        if has(request, b"level\0\x09\0\0\0majority") {
            let older = match mode {
                Mode::Lagging => Some(Older::Old),
                Mode::Behind if !has(request, b"afterClusterTime") => Some(Older::Past),
                _ => None,
            };
            if let Some(older) = older {
                let older = self.older(older);
                let at = place_of(request, self.name.as_bytes()).expect("it names its database");
                request[at..at + older.len()].copy_from_slice(older.as_bytes());
            }
            return false;
        }
        if !has(request, b"w\0\x09\0\0\0majority") {
            return false;
        }
        if mode == Mode::Behind {
            // Its answer says that everything before it is sure as well.
            self.set(Mode::Normal);
        }
        mode == Mode::Lagging
    }

    /// A write that has come through this door waits for most members. What comes back says whether they have it, or nothing if the case
    /// is over.
    pub fn hold(&self, door: &Arc<Door>) -> oneshot::Receiver<bool> {
        let (tell, hear) = oneshot::channel();
        // First this, because somebody can tell it at once.
        door.holds();
        self.held.lock().unwrap().push((Arc::clone(door), tell));
        hear
    }
}

fn place_of(message: &[u8], words: &[u8]) -> Option<usize> {
    let mut all = message.windows(words.len());
    all.position(|some| some == words)
}

/// Whether a message has these bytes somewhere.
pub fn has(message: &[u8], words: &[u8]) -> bool {
    place_of(message, words).is_some()
}
