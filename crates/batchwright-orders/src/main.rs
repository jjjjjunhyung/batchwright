//! Lets a few processes work on the real store for MongoDB, one request at a time, in an order that comes from a seed.
//!
//! ```sh
//! batchwright-orders <address> <first seed> <seconds> [<cases side by side> [<step>]]
//! ```
//!
//! MongoDB has no lock for a row that waits, so the store for it takes care in many places that what two processes do at the same moment
//! goes together. Each of them has a test of its own, which brings about one certain order. This looks for orders that nobody has thought
//! of: every process reaches the server through a door, and its requests wait there until it is their turn. Some of them get lost on the
//! way or arrive much later, and processes die. In most of the cases the server also behaves like a replica set whose members are
//! behind, and that loses its last writes in a failover, see [`cluster`].
//!
//! The seed also decides what the processes do. `seed % 3` stands for one of these, so a step of 3 stays with the same one:
//! - 0, [`names`]: versions of a program come to a step that each of them calls by another name;
//! - 1, [`again`]: a run is begun anew, given up and deleted while others start;
//! - 2, [`alone`]: several starts want to be alone.
//!
//! The address is that of a server on which this can make databases, such as
//! `mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs`. They are removed again. If something is wrong, it says so together
//! with the whole order. With 0 seconds only the case of the first seed is played. Its order is the same each time, unless something
//! in it depends on how long it takes, such as a lease.

mod again;
mod alone;
mod cluster;
mod dice;
mod door;
mod names;
mod order;
mod place;

use batchwright::Result;
use dice::Dice;
use place::Place;
use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::runtime::Builder;

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match all_cases(&args) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

/// What became of all cases.
#[derive(Default)]
struct Total {
    /// How often there was a case of each kind.
    kinds: BTreeMap<String, u32>,
    wrong: Vec<u64>,
}

/// Returns whether everything was right.
fn all_cases(args: &[String]) -> Result<bool> {
    let (Some(address), 3..=5) = (args.first(), args.len()) else {
        Err("batchwright-orders <address> <first seed> <seconds> [<cases side by side> [<step>]]")?
    };
    let number = |at: usize, unless_given| -> Result<u64> {
        Ok(args.get(at).map_or(Ok(unless_given), |text| text.parse())?)
    };
    let began = Instant::now();
    let seeds = Seeds {
        first: number(1, 0)?,
        step: number(4, 1)?,
        most: u64::MAX,
        ends: began + Duration::from_secs(number(2, 0)?),
        count: AtomicU64::new(0),
    };
    let total = play_all(address, &seeds, number(3, 4)?)?;
    total.print(began.elapsed(), address);
    Ok(total.wrong.is_empty())
}

struct Seeds {
    first: u64,
    step: u64,
    /// How many cases there are at most.
    most: u64,
    /// When no more of them begin. The first one always does.
    ends: Instant,
    /// How many have begun.
    count: AtomicU64,
}

impl Seeds {
    fn next(&self) -> Option<u64> {
        let count = self.count.fetch_add(1, Relaxed);
        let is_over = count >= self.most || count > 0 && Instant::now() >= self.ends;
        (!is_over).then(|| self.first + count * self.step)
    }
}

fn play_all(address: &str, seeds: &Seeds, side_by_side: u64) -> Result<Total> {
    let total = Mutex::<Total>::default();
    std::thread::scope(|threads| -> Result<()> {
        let total = &total;
        let worker = |worker| threads.spawn(move || work(address, worker, seeds, total));
        let workers: Vec<_> = (0..side_by_side).map(worker).collect();
        for worker in workers {
            worker.join().expect("no worker panics")?;
        }
        Ok(())
    })?;
    Ok(total.into_inner().unwrap())
}

/// Plays one case after the other, with one thread for all of its processes.
fn work(address: &str, worker: u64, seeds: &Seeds, total: &Mutex<Total>) -> Result<()> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        // Each worker has databases of its own, because a failover takes everything back in them.
        let name = format!("orders_{}_{worker}", std::process::id());
        let (alone, cluster) = (format!("a{name}"), format!("c{name}"));
        let mut alone = Place::new(address, &alone, false).await?;
        let mut cluster = Place::new(address, &cluster, true).await?;
        while let Some(seed) = seeds.next() {
            let place = match seed / 3 % 4 {
                0 => &mut alone,
                _ => &mut cluster,
            };
            let played = play(place, seed).await;
            if played.is_err() {
                // Something of this case can still be under way, and the next one is not to blame for it.
                *place = place.anew(address).await?;
            }
            total.lock().unwrap().add(seed, played);
        }
        alone.remove().await?;
        cluster.remove().await
    })
}

/// Plays a case. Returns what kind of case it was, or what is wrong.
async fn play(place: &Place, seed: u64) -> Result<String, String> {
    place.cluster.clear().await;
    let dice = &mut Dice::new(seed);
    let played = match seed % 3 {
        0 => names::case(place, seed, dice).await,
        1 => again::case(place, seed, dice).await,
        _ => alone::case(place, seed, dice).await,
    };
    let kind = ["names", "again", "alone"][(seed % 3) as usize];
    played.map(|how| format!("{kind}: {how}"))
}

impl Total {
    fn add(&mut self, seed: u64, played: Result<String, String>) {
        match played {
            Ok(kind) => *self.kinds.entry(kind).or_default() += 1,
            Err(wrong) => {
                println!("WRONG seed {seed}: {wrong}");
                self.wrong.push(seed);
            }
        }
    }

    fn print(&self, took: Duration, address: &str) {
        for (kind, count) in &self.kinds {
            println!("{count:7} {kind}");
        }
        let count = self.kinds.values().sum::<u32>() as usize + self.wrong.len();
        println!(
            "{count} cases in {took:.0?}, {} WRONG {:?}",
            self.wrong.len(),
            self.wrong
        );
        if let Some(seed) = self.wrong.first() {
            println!("to play one of them again: batchwright-orders '{address}' {seed} 0");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A few cases that are always the same ones, so that this program works when weekly.yml plays many.
    #[test]
    fn nothing_goes_wrong_in_a_few_orders() {
        let Ok(address) = std::env::var("BATCHWRIGHT_MONGODB") else {
            eprintln!("left out: BATCHWRIGHT_MONGODB is not set");
            return;
        };
        let seeds = Seeds {
            first: 0,
            step: 1,
            most: 24,
            ends: Instant::now() + Duration::from_secs(3600),
            count: AtomicU64::new(0),
        };
        let total = play_all(&address, &seeds, 4).expect("they can be played");
        assert!(total.wrong.is_empty(), "see above: {:?}", total.wrong);
        assert_eq!(total.kinds.values().sum::<u32>(), 24);
    }
}
