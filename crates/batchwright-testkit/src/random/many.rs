//! Several processes at once. [`many`] gives each of them a thread and a runtime of its own, so it can stand still with
//! everything that it has begun. [`side_by_side`] has all of them on one thread, where the clock goes on by itself and the same
//! seed always does the same.

use super::send::Sends;
use super::write::Writes;
use super::{Model, Plan, Random, Seen, Setting, Times, Wrong, polled, prepare, unblock};
use crate::conformance::{Database, Tx};
use batchwright::{Counts, Cx, ErrorKind};
use futures_util::future::join_all;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::thread;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::time::sleep;

/// The processes have a lease of a second, so nobody waits for longer than some of these. But each call can take half a second if the disk
/// of the database has much else to do.
const LIMIT: Duration = Duration::from_secs(300);

/// How many cases one database is for.
const CASES: u64 = 500;

/// Runs cases that write and cases that send, by turns, and at most so many of them at the same time. Does nothing if there is
/// no database. `database` makes a new one now and then, so that there are never too many runs in it.
pub fn many<D: Database + Sync>(
    seeds: Range<u64>,
    at_once: u64,
    database: impl AsyncFn() -> Option<D>,
) {
    // Its connections have to work while this thread waits for the others.
    let runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build();
    let runtime = runtime.expect("no runtime");
    let (count, mut vanished) = (seeds.end - seeds.start, 0);
    for first in seeds.clone().step_by(CASES as usize) {
        let Some(database) = runtime.block_on(database()) else {
            return;
        };
        runtime.block_on(prepare(&database));
        let some = first..seeds.end.min(first + CASES);
        let ended = run_some(some, at_once, (&database, runtime.handle()));
        runtime.block_on(database.remove());
        vanished += ended.unwrap_or_else(|wrong| panic!("many, {wrong}"));
    }
    println!("many: {count} cases, in which {vanished} processes have vanished");
}

/// Returns how many processes have vanished, or what is wrong with the first case that goes wrong.
fn run_some<D: Database + Sync>(
    seeds: Range<u64>,
    at_once: u64,
    database: (&D, &Handle),
) -> Result<usize, Wrong> {
    let at_once = at_once.min(seeds.end - seeds.start);
    // A process with a lease of a second can lose its part at any moment, also between the note about some items and the call
    // for them.
    let setting = Setting {
        has_faults: true,
        ..Setting::in_real_time()
    };
    let next = Mutex::new(seeds);
    let (wrong, vanished) = (Mutex::new(None::<Wrong>), AtomicUsize::new(0));
    thread::scope(|scope| {
        for _ in 0..at_once {
            scope.spawn(|| {
                loop {
                    // Not in the head of the loop, which would keep the lock for all of a case.
                    let seed = super::lock(&next).next();
                    let Some(seed) = seed.filter(|_| super::lock(&wrong).is_none()) else {
                        return;
                    };
                    let ended = match seed % 2 {
                        0 => one::<Writes, D>(database, &setting, seed),
                        _ => one::<Sends, D>(database, &setting, seed),
                    };
                    match ended {
                        Ok(its) => _ = vanished.fetch_add(its, Relaxed),
                        Err(what) => {
                            _ = super::lock(&wrong).get_or_insert(format!("seed {seed}: {what}"))
                        }
                    }
                }
            });
        }
    });
    match super::lock(&wrong).take() {
        Some(wrong) => Err(wrong),
        None => Ok(vanished.into_inner()),
    }
}

/// The same as [`many`], one case after the other on a clock that goes on by itself. `database` makes one for the case with this seed.
pub async fn side_by_side<D: Database>(
    seeds: Range<u64>,
    setting: &Setting,
    database: impl AsyncFn(u64) -> D,
) {
    let count = seeds.end - seeds.start;
    for seed in seeds {
        let database = database(seed).await;
        prepare(&database).await;
        let ended = match seed % 2 {
            0 => together::<Writes, D>(&database, setting, seed).await,
            _ => together::<Sends, D>(&database, setting, seed).await,
        };
        if let Err(wrong) = ended {
            panic!("side by side, seed {seed}: {wrong}");
        }
        database.remove().await;
    }
    println!("side by side: {count} cases");
}

async fn together<M: Model, D: Database>(
    database: &D,
    setting: &Setting,
    seed: u64,
) -> Result<(), Wrong> {
    let mut random = Random(seed);
    let case = M::new(&mut random, seed, setting, false);
    let processes = 2 + random.below(3);
    let processes = (0..processes).map(|_| {
        let (mut random, case) = (Random(random.next()), &case);
        async move {
            for number in 1..=60 {
                let last = number > 15;
                let mut plan = Plan::new(&mut random, last, case.common());
                case.change(&mut plan, &mut random, last);
                case.common().begin();
                let store = database.unlucky().await;
                let work = async |cx: Cx<Tx<D>>| case.work::<D>(database, &cx, &plan).await;
                let run = case.common().job(setting).run(&store, work);
                let run = polled(database.live(&store, run), plan.polls);
                match run.await {
                    Some(Some(Ok(report))) => return Ok(report.value),
                    Some(Some(Err(error))) => unblock(database, case.common(), &error).await?,
                    _ => {}
                }
                sleep(Duration::from_millis(random.below(10_000))).await;
            }
            Err("a process never comes to the end of the run".to_string())
        }
    });
    let mut counts = Counts::default();
    for ended in join_all(processes).await {
        counts = ended?;
    }
    if let Some(wrong) = case.wrong() {
        return Err(wrong);
    }
    let store = database.process().await;
    let seen = Seen::look(database, &store, case.common()).await?;
    case.look_at_end(&seen, counts)
}

fn runtime() -> Runtime {
    let runtime = Builder::new_current_thread().enable_all().build();
    runtime.expect("no runtime")
}

/// Returns how many processes have vanished.
fn one<M: Model, D: Database + Sync>(
    (database, its): (&D, &Handle),
    setting: &Setting,
    seed: u64,
) -> Result<usize, Wrong> {
    let mut random = Random(seed);
    let case = M::new(&mut random, seed, setting, false);
    let most = random.below(4) as u32;
    let (vanish, began) = (Times::new(most), Instant::now());
    let ended: Vec<_> = thread::scope(|scope| {
        let processes = 2 + random.below(3);
        let processes = (0..processes).map(|_| {
            let (random, case, vanish) = (Random(random.next()), &case, &vanish);
            scope.spawn(move || process(database, setting, case, random, vanish, began))
        });
        // All of them have to begin before one is waited for.
        let processes: Vec<_> = processes.collect();
        let ended = processes.into_iter().map(|process| process.join());
        ended
            .map(|ended| ended.unwrap_or_else(|_| Err("a process has panicked".into())))
            .collect()
    });
    let mut counts = Counts::default();
    for ended in ended {
        counts = ended?;
    }
    if let Some(wrong) = case.wrong() {
        return Err(wrong);
    }
    // Where the connections of the database are at home. They are of no use once their runtime has ended.
    let seen = its.block_on(async {
        let store = database.process().await;
        Seen::look(database, &store, case.common()).await
    });
    case.look_at_end(&seen?, counts)?;
    Ok((most - vanish.left()) as usize)
}

/// Starts the job until the run is completed.
fn process<M: Model, D: Database>(
    database: &D,
    setting: &Setting,
    case: &M,
    mut random: Random,
    vanish: &Times,
    began: Instant,
) -> Result<Counts, Wrong> {
    let runtime = runtime();
    for number in 1.. {
        if began.elapsed() > LIMIT {
            return Err(format!(
                "a process has not come to its end after {number} starts"
            ));
        }
        let last = number > 6;
        let mut plan = Plan::new(&mut random, last, case.common());
        let vanishes = !last && random.one_in(4) && vanish.take();
        if vanishes {
            plan.polls = Some(5 + random.below(200) as usize);
        }
        case.change(&mut plan, &mut random, last);
        case.common().begin();
        let store = runtime.block_on(database.process());
        let job = case.common().job(setting).lease(Duration::from_secs(1));
        let mut work = Box::pin(async {
            let work = async |cx: Cx<Tx<D>>| case.work::<D>(database, &cx, &plan).await;
            job.run(&store, work).await
        });
        let ended = runtime.block_on(polled(work.as_mut(), plan.polls));
        let nap = match ended {
            // It stands still from now on, and nothing that it holds is given back while another process takes its place.
            None if vanishes => return process(database, setting, case, random, vanish, began),
            None => {
                drop(work);
                20
            }
            Some(Ok(report)) => return Ok(report.value),
            Some(Err(error)) => match error.kind() {
                ErrorKind::Function | ErrorKind::Stopped => 5,
                ErrorKind::GivenUp => {
                    runtime.block_on(unblock(database, case.common(), &error))?;
                    5
                }
                _ => return Err(format!("no start should end like this: {error:?}")),
            },
        };
        runtime.block_on(async { sleep(Duration::from_millis(nap)).await });
    }
    unreachable!("there is always another start")
}
