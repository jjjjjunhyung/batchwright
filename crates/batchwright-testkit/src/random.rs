//! Random jobs, with a model of what has to come out.
//!
//! The [explorer](crate::explore) tries every fault at every point of one job. This goes the other way round: each case is
//! another job, with other items, settings and errors. Each of its starts has settings of its own, and some are dropped in the
//! middle or asked to stop. After each of them, and at the end, the model looks at every item.
//! - [`mod@write`] is about steps that write.
//! - [`mod@send`] is about steps that send, with a receiver that remembers what it got.
//! - [`mod@many`] has several processes at once for both.
//! - [`mod@faulty`] is a database whose processes have bad luck.
//!
//! The tests run some cases that are always the same ones. For more of them there are two variables of the environment:
//! `BATCHWRIGHT_CASES` says how many, and `BATCHWRIGHT_SEED` with which one to begin.
//!
//! ```sh
//! BATCHWRIGHT_CASES=100000 cargo test --release -p batchwright-testkit random
//! ```
//!
//! A test that fails names the seed of the first case that went wrong. To see what happens in this one, run it alone, with its
//! seed and with `BATCHWRIGHT_CASES=1`. Then everything about it is printed.

pub mod faulty;
pub mod many;
pub mod send;
pub mod write;

use crate::conformance::{Database, Tx};
use batchwright::store::{RejectInfo, RunQuery, Store};
use batchwright::{
    Counts, Cx, Error, ErrorKind, Job, Keep, Part, Reader, Reading, Record, Result, Source, fatal,
    passing, raw,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;
use std::ops::{Range, RangeInclusive};
use std::pin::pin;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::sleep;

/// What was found to be wrong.
type Wrong = String;

/// How many items a part has at most. The rows of a case have to be told from those of others.
const ITEMS: i64 = 1000;
/// How many parts a case has at most.
const PARTS: i64 = 10;

/// The seeds of the cases to run: so many, unless the environment says something else.
pub fn seeds(usual: u64) -> Range<u64> {
    let number = |name| {
        let text = std::env::var(name).ok()?;
        Some(
            text.parse::<u64>()
                .unwrap_or_else(|_| panic!("{name} is no number: {text}")),
        )
    };
    let first = number("BATCHWRIGHT_SEED").unwrap_or(0);
    first..first + number("BATCHWRIGHT_CASES").unwrap_or(usual)
}

/// What is special about the database of some cases.
#[derive(Debug, Clone)]
pub struct Setting {
    /// The pauses between two tries.
    pub pauses: RangeInclusive<Duration>,
    /// Whether its calls fail now and then, so that a start can end with such an error.
    pub has_faults: bool,
    /// How many cases one database is for.
    pub cases: usize,
}

impl Setting {
    /// For a clock that goes on by itself when nobody has anything to do.
    pub fn in_memory() -> Self {
        Setting {
            pauses: Duration::from_millis(200)..=Duration::from_secs(30),
            has_faults: false,
            cases: 500,
        }
    }

    /// The same for a [`Faulty`](faulty::Faulty) database.
    pub fn with_faults() -> Self {
        Setting {
            has_faults: true,
            cases: 1,
            ..Setting::in_memory()
        }
    }

    /// For one that does not, and for the real databases.
    pub fn in_real_time() -> Self {
        Setting {
            pauses: Duration::from_millis(1)..=Duration::from_millis(5),
            has_faults: false,
            cases: 500,
        }
    }
}

/// One kind of random jobs.
pub(crate) trait Model: Sized + Send + Sync + 'static {
    /// A case. Without `fatal` no function says that it is no use to go on.
    fn new(random: &mut Random, seed: u64, setting: &Setting, fatal: bool) -> Self;

    fn common(&self) -> &Common;

    /// What else is special about this case.
    fn tell(&self) -> String;

    /// Changes the plan for the next start, if this kind needs another one.
    fn change(&self, _plan: &mut Plan, _random: &mut Random, _last: bool) {}

    /// What is done with the items of the step, or of one of its parts.
    async fn part<D: Database, S: Source<Item = i64>>(
        &self,
        database: &D,
        items: Reading<Tx<D>, S, Keep>,
        at: (usize, &Plan),
    ) -> Result<Counts>;

    /// What the job does in one start.
    async fn work<D: Database>(&self, database: &D, cx: &Cx<Tx<D>>, plan: &Plan) -> Result<Counts> {
        match self.common().ours {
            true => self.read::<D, true>(database, cx, plan).await,
            false => self.read::<D, false>(database, cx, plan).await,
        }
    }

    async fn read<D: Database, const OURS: bool>(
        &self,
        database: &D,
        cx: &Cx<Tx<D>>,
        plan: &Plan,
    ) -> Result<Counts> {
        let case = self.common();
        let source = |part: usize| Scripted::<OURS>(Arc::clone(&case.parts[part]));
        let step = cx.step("items");
        if !case.is_split {
            // All that the kinds can do is in here, which is too much for the stack of a test.
            return Box::pin(self.part(database, step.read(source(0)), (0, plan))).await;
        }
        let parts = step.parts(async || Ok((0..case.parts.len()).collect::<Vec<_>>()));
        let parts = match plan.of_all {
            Some(all) => parts.max_rejects(all),
            None => parts,
        };
        let each = async |part: Part<Tx<D>>, at: usize| {
            Box::pin(self.part(database, part.read(source(at)), (at, plan))).await?;
            Ok(())
        };
        Ok(parts.each(plan.workers, each).await?)
    }

    /// Looks at what a start has done that nobody else has worked beside. `before` is how everything was in front of it. Without luck
    /// there can be reasons for its end that are not in the items.
    fn look_at_start(
        &self,
        plan: &Plan,
        before: &Seen,
        now: &Seen,
        ended: (&Ended, bool),
    ) -> Result<(), Wrong>;

    /// Looks at what a completed run has done.
    fn look_at_end(&self, seen: &Seen, counts: Counts) -> Result<(), Wrong>;

    /// What the functions of the job have found to be wrong.
    fn wrong(&self) -> Option<Wrong> {
        None
    }
}

/// Runs cases, one after the other. Panics at the first one that goes wrong. `database` makes one for the case with this seed
/// and some after it, so that there are never too many runs in it.
pub(crate) async fn run_all<M: Model, D: Database>(
    name: &str,
    seeds: Range<u64>,
    setting: &Setting,
    database: impl AsyncFn(u64) -> Option<D>,
) {
    let (count, mut starts) = (seeds.end - seeds.start, 0);
    let mut seeds = seeds.peekable();
    while let Some(first) = seeds.peek().copied() {
        let Some(database) = database(first).await else {
            return;
        };
        prepare(&database).await;
        let mut found = None;
        for seed in seeds.by_ref().take(setting.cases) {
            // Alone it is looked at more closely.
            let tells = count == 1;
            match run_one::<M, D>(&database, setting, seed, tells).await {
                Ok(its) => starts += its,
                Err(wrong) => {
                    found = Some(format!("{name}, seed {seed}: {wrong}"));
                    break;
                }
            }
        }
        database.remove().await;
        assert!(found.is_none(), "{}", found.unwrap_or_default());
    }
    println!("{name}: {count} cases with {starts} starts");
}

/// A row that is there from the beginning, so that the database refuses it for everybody else.
const TAKEN: i64 = -1;

/// Puts that row there.
async fn prepare<D: Database>(database: &D) {
    let store = database.process().await;
    let put = async |tx: &mut Tx<D>| database.put(tx, TAKEN).await;
    let job =
        Job::new("random", "taken").run(&store, async |cx| Ok(cx.step("put").tx(put).await?));
    let _ = job.await.expect("the row cannot be written");
}

/// Starts a case until it is completed. Returns how many starts that took.
async fn run_one<M: Model, D: Database>(
    database: &D,
    setting: &Setting,
    seed: u64,
    tells: bool,
) -> Result<usize, Wrong> {
    let mut random = Random(seed);
    let case = M::new(&mut random, seed, setting, true);
    if tells {
        println!("{}{}", case.common(), case.tell());
    }
    let mut before = Seen::default();
    for number in 1..=60 {
        let last = number > 15;
        let mut plan = Plan::new(&mut random, last, case.common());
        case.change(&mut plan, &mut random, last);
        before.busy = case.common().begin();
        if tells {
            println!("start {number}: {plan:?}");
        }
        let store = database.unlucky().await;
        let work = async |cx: Cx<Tx<D>>| case.work::<D>(database, &cx, &plan).await;
        let run = Box::pin(case.common().job(setting).run(&store, work));
        let run = database.live(&store, run);
        let ended = match polled(run, plan.polls).await {
            Some(Some(Ok(report))) => Ended::Completed(report.value),
            Some(Some(Err(error))) => Ended::Failed(error),
            Some(None) | None => Ended::Dropped,
        };
        // What it has left behind goes on.
        for _ in 0..3 {
            yield_now().await;
        }
        if setting.has_faults {
            // Its last commit can still be on its way, and take effect later than all of this.
            sleep(Duration::from_secs(60)).await;
        }
        let looker = database.process().await;
        let now = match ended {
            Ended::Dropped => Seen::settled(database, &looker, case.common()).await?,
            _ => Seen::look(database, &looker, case.common()).await?,
        };
        if tells {
            println!("    {ended:?}\n    {now}");
        }
        if let Some(wrong) = case.wrong() {
            return Err(wrong);
        }
        let had_luck = database.had_luck(&store);
        if let Ended::Failed(error) = &ended {
            let is_usual = match error.kind() {
                ErrorKind::Function | ErrorKind::Stopped => true,
                // Those before it can have died on the same part.
                ErrorKind::GivenUp => setting.has_faults,
                _ => false,
            };
            if had_luck && !is_usual {
                return Err(format!("no start should end like this: {error:?}"));
            }
            unblock(database, case.common(), error).await?;
        }
        case.look_at_start(&plan, &before, &now, (&ended, had_luck))?;
        if let Ended::Completed(counts) = ended {
            case.look_at_end(&now, counts)?;
            return Ok(number);
        }
        before = now;
    }
    Err("it is never completed".into())
}

/// If too many processes have died on a part one after another, nobody works on it any more until an operator says so (R13).
async fn unblock<D: Database>(database: &D, case: &Common, error: &Error) -> Result<(), Wrong> {
    if error.kind() != ErrorKind::GivenUp {
        return Ok(());
    }
    let (store, name) = (database.process().await, case.name());
    asked(async || store.unblock(&name, "1").await).await?;
    Ok(())
}

/// Numbers that are always the same for the same seed.
#[derive(Debug, Clone)]
pub(crate) struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut next = self.0;
        next = (next ^ (next >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        next = (next ^ (next >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        next ^ (next >> 31)
    }

    fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }

    fn one_in(&mut self, all: u64) -> bool {
        self.below(all) == 0
    }

    fn pick<T: Clone>(&mut self, all: &[T]) -> T {
        all[self.below(all.len() as u64) as usize].clone()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How often something still happens.
#[derive(Debug, Default)]
struct Times(Mutex<u32>);

impl Times {
    fn new(times: u32) -> Self {
        Times(Mutex::new(times))
    }

    fn left(&self) -> u32 {
        *lock(&self.0)
    }

    /// Whether it happens now, which is once less after this.
    fn take(&self) -> bool {
        let mut left = lock(&self.0);
        let takes = *left > 0;
        *left -= u32::from(takes);
        takes
    }
}

/// What is the matter with an item, in every start.
#[derive(Debug, Clone, Copy, PartialEq)]
enum What {
    Fine,
    /// The source cannot read it.
    BadRead,
    /// Its function leaves it out.
    LeftOut,
    /// Its function does not want it.
    BadWork,
    /// The function for the whole chunk does not want it.
    BadPrice,
    /// The writer or the receiver does not want it.
    BadEnd,
}

/// An item, and how often it is in the way of somebody.
#[derive(Debug)]
struct Item {
    what: What,
    /// The source fails in front of it, with an error that passes.
    source: Times,
    /// It cannot be read for a moment.
    record: Times,
    /// Its function is busy.
    work: Times,
    /// The function for the whole chunk has no time for it.
    price: Times,
    /// The writer or the receiver is busy.
    end: Times,
    /// There is no answer from the receiver.
    lost: Times,
    /// Its function says that it is no use to go on.
    fatal: Times,
    /// The function leaves it out from the second start on.
    left_out_later: bool,
    /// The writer cannot take it in one call with this one.
    not_with: Option<i64>,
    /// Only one item of the part can have this value, and that is the first one that is written.
    value: Option<i64>,
    /// The database does not take it if this one was not written.
    needs: Option<i64>,
    /// Who does not want it, if it is a bad one for the writer.
    refused_by: By,
    /// The same one refuses it when the writer gets it alone, although it is a good one: somebody else was faster, and gives up then.
    rival: Times,
    /// The writer has a mistake, and fails because of it. That says nothing about the item.
    mistake: Times,
}

/// Who refuses an item that is there to be written.
#[derive(Debug, Clone, Copy, PartialEq)]
enum By {
    /// The function of the job.
    Writer,
    /// The database, at once.
    Database,
    /// The same, but only at the end of the transaction.
    Commit,
}

/// What is special about it.
impl fmt::Display for Item {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.what)?;
        let times = [
            ("source", &self.source),
            ("record", &self.record),
            ("work", &self.work),
            ("price", &self.price),
            ("end", &self.end),
            ("lost", &self.lost),
            ("fatal", &self.fatal),
            ("rival", &self.rival),
            ("mistake", &self.mistake),
        ];
        for (name, times) in times.iter().filter(|(_, times)| times.left() > 0) {
            write!(f, ", {name} {}", times.left())?;
        }
        if self.left_out_later {
            write!(f, ", left out later")?;
        }
        if self.what == What::BadEnd || self.rival.left() > 0 {
            write!(f, ", by {:?}", self.refused_by)?;
        }
        let others = [
            ("not with", self.not_with),
            ("value", self.value),
            ("needs", self.needs),
        ];
        for (name, other) in others {
            if let Some(other) = other {
                write!(f, ", {name} {other}")?;
            }
        }
        Ok(())
    }
}

/// How often an item was in the way of somebody when a start began.
#[derive(Debug, Clone, Copy)]
struct Busy {
    record: u32,
    /// Of both functions that work on it.
    work: u32,
    /// Of the receiver, with the times when there is no answer.
    end: u32,
    /// Whether it is no use to go on with it, or the writer has a mistake.
    fatal: bool,
    mistake: bool,
}

impl Item {
    fn busy(&self) -> Busy {
        Busy {
            record: self.record.left(),
            work: self.work.left() + self.price.left(),
            end: self.end.left() + self.lost.left(),
            fatal: self.fatal.left() > 0,
            mistake: self.mistake.left() > 0,
        }
    }
}

/// The items of a part, and what happens to them.
#[derive(Debug)]
struct Script {
    items: Vec<Item>,
    random: Mutex<Random>,
    /// How often the function for a whole chunk fails for all of them.
    away: Times,
    /// Which start this is.
    start: AtomicUsize,
}

impl Script {
    fn new(random: &mut Random, calm: bool, fatal: bool) -> Self {
        let items = random.pick(&[0, 1, 2, 3, 5, 8, 13, 21, 40]);
        let density = random.pick(&[2, 4, 10, 30]);
        let item = |at: i64| {
            use What::{BadEnd, BadPrice, BadRead, BadWork, Fine, LeftOut};
            let what = match random.one_in(density) {
                true => random.pick(&[BadRead, LeftOut, BadWork, BadPrice, BadEnd, BadEnd]),
                false => Fine,
            };
            let mut times = |one_in| {
                let is_busy = !calm && random.one_in(one_in);
                Times::new(if is_busy {
                    1 + random.below(4) as u32
                } else {
                    0
                })
            };
            let mut item = Item {
                what,
                source: times(20),
                record: times(25),
                work: times(12),
                price: times(15),
                end: times(12),
                lost: times(10),
                fatal: Times::new(u32::from(fatal && random.one_in(60))),
                left_out_later: random.one_in(25),
                not_with: (at > 0 && random.one_in(8)).then(|| random.below(at as u64) as i64),
                value: None,
                needs: None,
                refused_by: random.pick(&[By::Writer, By::Database, By::Database, By::Commit]),
                // Twice in a row, and it would be to blame.
                rival: Times::new(u32::from(!calm && random.one_in(8))),
                mistake: Times::new(u32::from(fatal && random.one_in(60))),
            };
            // Not both of them, so that the first statement for an item is the one that can be refused, and nothing of it stays.
            match random.below(4 * density) {
                0 | 1 => item.value = Some(random.below(3) as i64),
                2 | 3 if at > 0 => item.needs = Some(random.below(at as u64) as i64),
                _ => {}
            }
            item
        };
        let items = (0..items).map(item).collect();
        Script {
            items,
            away: Times::new(if calm { 0 } else { random.pick(&[0, 0, 1, 3]) }),
            random: Mutex::new(Random(random.next())),
            start: AtomicUsize::new(0),
        }
    }

    /// Goes on at once, or lets others go first.
    async fn moment(&self) {
        let next = lock(&self.random).below(8);
        match next {
            0 => yield_now().await,
            1 => sleep(Duration::from_millis(1)).await,
            _ => {}
        }
    }

    fn of(&self, item: i64) -> &Item {
        &self.items[item as usize]
    }

    /// What the function for a single item does.
    async fn work(&self, item: i64) -> Result<Option<i64>> {
        self.moment().await;
        let its = self.of(item);
        if its.fatal.take() {
            return Err(fatal(format!("it is no use to go on at {item}")));
        }
        if its.work.take() {
            return Err(passing(format!("the function is busy at {item}")));
        }
        let is_left_out = its.left_out_later && self.start.load(Relaxed) > 1;
        match its.what {
            What::LeftOut => Ok(None),
            _ if is_left_out => Ok(None),
            What::BadWork => Err(format!("the function does not want {item}").into()),
            _ => Ok(Some(item)),
        }
    }

    /// What the one for the whole chunk does.
    async fn prices(&self, items: Vec<i64>) -> Result<Vec<Result<i64>>> {
        self.moment().await;
        if self.away.take() {
            return Err(passing("the service for prices is away"));
        }
        let price = |item: i64| match self.of(item) {
            its if its.price.take() => Err(passing(format!("there is no time for {item}"))),
            its if its.what == What::BadPrice => Err(format!("{item} has no price").into()),
            _ => Ok(item),
        };
        Ok(items.into_iter().map(price).collect())
    }

    fn busy(&self) -> Vec<Busy> {
        self.items.iter().map(Item::busy).collect()
    }
}

/// Reads the items of a script. With `OURS` it is like a source of the crate, which sees by itself to positions that come
/// twice, and lets go of a record that nobody waits for any more.
#[derive(Debug, Clone)]
struct Scripted<const OURS: bool>(Arc<Script>);

#[derive(Debug)]
struct ScriptedReader(Arc<Script>, i64);

impl<const OURS: bool> Source for Scripted<OURS> {
    type Item = i64;
    type Position = i64;
    type Reader = ScriptedReader;
    const SURE: bool = OURS;
    const LETS_GO: bool = OURS;

    async fn describe(&self) -> Result<Value> {
        self.0.moment().await;
        Ok(json!({ "items": self.0.items.len() }))
    }

    async fn open(&self, after: Option<i64>) -> Result<ScriptedReader> {
        self.0.moment().await;
        let next = after.map_or(0, |after| after + 1);
        Ok(ScriptedReader(Arc::clone(&self.0), next))
    }
}

impl Reader for ScriptedReader {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        self.0.moment().await;
        let at = self.1;
        let Some(item) = self.0.items.get(at as usize) else {
            return Ok(None);
        };
        if item.source.take() {
            return Err(passing(format!("the source is busy at {at}")));
        }
        self.1 += 1;
        let record = match item.what {
            _ if item.record.take() => Err(passing(format!("the record {at} is busy"))),
            What::BadRead => Err(raw(line(at), format!("the record {at} is broken"))),
            _ => Ok(at),
        };
        Ok(Some((record, at)))
    }
}

/// The text of a record that cannot be read.
fn line(at: i64) -> String {
    format!("line {at}")
}

/// What is kept of any other one.
fn text(item: &i64) -> String {
    format!("item {item}")
}

/// What is set for one start.
#[derive(Debug, Clone)]
pub(crate) struct Plan {
    chunks: Option<usize>,
    at_once: usize,
    or_after: Option<Duration>,
    at_least: u64,
    max_rejects: Option<u64>,
    share: Option<(f64, u64)>,
    /// The limit for all parts together, if there are parts.
    of_all: Option<u64>,
    max_in_doubt: Option<u64>,
    tries: Option<u32>,
    keeps: bool,
    workers: usize,
    /// It is dropped after so many polls.
    polls: Option<usize>,
    /// It is asked to stop after so many calls of the function that writes or sends.
    stop: Option<usize>,
}

impl Plan {
    /// The last ones allow everything, so that a case comes to its end.
    fn new(random: &mut Random, last: bool, case: &Common) -> Self {
        let share = |random: &mut Random| {
            let share = random.pick(&[0.0, 0.1, 0.3, 0.5, 1.0]);
            (share, random.pick(&[1, 2, 5, 10, 100]))
        };
        let chunks = random.pick(&[None, Some(1), Some(2), Some(3), Some(4), Some(7), Some(16)]);
        let or_after = random.pick(&[None, None, Some(1), Some(3), Some(300), Some(5_000)]);
        let polls = 1 + random.below(400);
        let mut plan = Plan {
            chunks,
            at_once: random.pick(&[1, 1, 2, 3, 8]),
            or_after: or_after.map(Duration::from_millis),
            at_least: random.pick(&[0, 0, 0, 1, 3, 10]),
            max_rejects: random.pick(&[None, Some(0), Some(1), Some(2), Some(5), Some(100)]),
            share: random.one_in(3).then(|| share(random)),
            of_all: random.pick(&[None, None, Some(1), Some(4), Some(100)]),
            max_in_doubt: random.pick(&[None, Some(0), Some(1), Some(3), Some(100)]),
            tries: random.pick(&[None, None, Some(1), Some(2), Some(5)]),
            keeps: random.one_in(2),
            workers: 1 + random.below(4) as usize,
            polls: random.one_in(3).then_some(polls as usize),
            stop: random.one_in(6).then(|| 1 + random.below(6) as usize),
        };
        if last {
            (plan.at_least, plan.share, plan.of_all, plan.tries) = (0, None, None, None);
            (plan.max_rejects, plan.max_in_doubt) = (Some(u64::MAX), Some(u64::MAX));
            (plan.polls, plan.stop) = (None, None);
        }
        // This is a setting of a step with parts.
        plan.of_all = plan.of_all.filter(|_| case.is_split);
        plan
    }

    /// A reading with all of this, for a step that sends with [`Doubt::Record`](batchwright::Doubt::Record) or any other one.
    fn set<D: Database, S: Source<Item = i64>, P>(
        &self,
        items: Reading<Tx<D>, S, P>,
        records_doubts: bool,
    ) -> Reading<Tx<D>, S, P> {
        let mut items = items.at_once(self.at_once).at_least(self.at_least);
        if let Some(chunks) = self.chunks {
            items = items.chunks(chunks);
        }
        if let Some(or_after) = self.or_after {
            items = items.or_after(or_after);
        }
        if let Some(max_rejects) = self.max_rejects {
            items = items.max_rejects(max_rejects);
        }
        if let Some((share, from)) = self.share {
            items = items.max_reject_share(share, from);
        }
        if let Some(tries) = self.tries {
            items = items.tries(tries);
        }
        if let Some(max_in_doubt) = self.max_in_doubt.filter(|_| records_doubts) {
            items = items.max_in_doubt(max_in_doubt);
        }
        match self.keeps {
            true => items.keep_rejected(text),
            false => items,
        }
    }

    /// Whether the step ends in front of the record with this number, counted from 0, if so many are set aside then. `is_bad`
    /// is whether this one is among them, and `is_last` whether the part has no more.
    fn is_too_many(&self, at: usize, aside: u64, is_bad: bool, is_last: bool) -> bool {
        // Without any limit nothing can be set aside, and a share or the limit of all parts is one.
        let none = if self.share.is_some() || self.of_all.is_some() {
            u64::MAX
        } else {
            0
        };
        if is_bad && aside > self.max_rejects.unwrap_or(none) {
            return true;
        }
        let Some((share, from)) = self.share else {
            return false;
        };
        let number = at as u64 + 1;
        let is_asked = number == from || is_last || is_bad && number > from;
        is_asked && aside as f64 / number as f64 > share
    }

    /// Whether an item can be set aside like this. `what` is the matter with it, and `busy` is how it was when the start began.
    fn allows(&self, kind: &str, what: What, busy: Busy, has_prices: bool) -> bool {
        let is_tried = |times: u32| self.tries.is_some_and(|tries| times >= tries);
        match kind {
            "read" => what == What::BadRead || is_tried(busy.record),
            "work" => {
                let has_no_price = has_prices && what == What::BadPrice;
                what == What::BadWork || has_no_price || is_tried(busy.work)
            }
            "write" => what == What::BadEnd,
            "send" => what == What::BadEnd || is_tried(busy.end),
            _ => false,
        }
    }

    /// The text that has to be stored with an item that is set aside or in doubt.
    fn text(&self, reject: &RejectInfo) -> Option<String> {
        let at = reject.position.as_i64().unwrap_or(-1);
        // One that was busy for too long is no broken one.
        let is_broken = reject.kind == "read" && reject.reason.contains("is broken");
        match reject.kind.as_str() {
            _ if !self.keeps => None,
            "read" => is_broken.then(|| line(at)),
            _ => Some(text(&at)),
        }
    }
}

/// How a start has ended.
#[derive(Debug)]
pub(crate) enum Ended {
    Completed(Counts),
    Failed(Error),
    /// Somebody has dropped it, or it has died.
    Dropped,
}

/// What a run has done by now.
#[derive(Debug, Default)]
pub(crate) struct Seen {
    state: String,
    counts: Counts,
    /// Everything that was set aside or is in doubt, by the part and the item.
    gone: BTreeMap<(usize, i64), RejectInfo>,
    /// What the functions of the job have written, see [`Common::row`].
    rows: Vec<i64>,
    /// How often the items were in the way of somebody after that, by the part.
    busy: Vec<Vec<Busy>>,
}

impl Seen {
    /// Looks at a run from outside.
    async fn look<D: Database>(
        database: &D,
        store: &D::Store,
        case: &Common,
    ) -> Result<Seen, Wrong> {
        let (first, last) = (case.row(0, 0, false), case.row(PARTS as usize, 0, false));
        let mut seen = Seen {
            rows: database.rows_between(first, last).await,
            ..Seen::default()
        };
        let runs = RunQuery::new().job(case.name());
        let Some(info) = asked(async || store.runs(&runs).await).await?.pop() else {
            return Ok(seen);
        };
        let gone = asked(async || store.rejects(info.run, 0, 100_000).await).await?;
        for reject in gone {
            let at = reject.position.as_i64().ok_or("a position is no number")?;
            let at = (reject.part as usize, at);
            if let Some(other) = seen.gone.insert(at, reject) {
                return Err(format!("{at:?} was recorded twice: {other:?}"));
            }
        }
        let steps = asked(async || store.steps(info.run).await).await?;
        seen.counts = steps.first().map(|step| step.counts).unwrap_or_default();
        seen.state = info.state;
        Ok(seen)
    }

    /// The same after a start that was dropped. Its last commit can be on its way to a real database, and come in the middle of a look: then
    /// the rows would be those from before, and the rejects not. So this looks until nothing changes any more.
    async fn settled<D: Database>(
        database: &D,
        store: &D::Store,
        case: &Common,
    ) -> Result<Seen, Wrong> {
        let mut seen = Seen::look(database, store, case).await?;
        loop {
            sleep(Duration::from_millis(30)).await;
            let now = Seen::look(database, store, case).await?;
            if now.to_string() == seen.to_string() {
                return Ok(now);
            }
            seen = now;
        }
    }

    fn kind(&self, part: usize, item: i64) -> Option<&str> {
        self.gone.get(&(part, item)).map(|reject| &*reject.kind)
    }

    /// How many items of a part up to this one were set aside. Those in doubt are not among them.
    fn aside(&self, part: usize, item: i64) -> u64 {
        let its = self.gone.range((part, 0)..=(part, item));
        its.filter(|(_, reject)| reject.kind != "doubt").count() as u64
    }

    fn in_doubt(&self, part: usize) -> u64 {
        let its = self.gone.range((part, 0)..(part + 1, 0));
        its.filter(|(_, reject)| reject.kind == "doubt").count() as u64
    }
}

/// Asks until there is an answer. A server that has too much to do can close a connection, which says nothing about the job.
async fn asked<T>(ask: impl AsyncFn() -> Result<T, Error>) -> Result<T, Wrong> {
    let mut left = 300;
    loop {
        left -= 1;
        match ask().await {
            Err(e) if e.kind() == ErrorKind::Unavailable && left > 0 => {
                sleep(Duration::from_millis(200)).await;
            }
            asked => return asked.map_err(|e| format!("the store cannot be asked: {e:?}")),
        }
    }
}

impl fmt::Display for Seen {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}, {:?}, rows {:?}", self.state, self.counts, self.rows)?;
        for (at, reject) in &self.gone {
            write!(
                f,
                "\n    {at:?}: {}, {}, {:?}",
                reject.kind, reject.reason, reject.item
            )?;
        }
        Ok(())
    }
}

/// What a case has, whatever it does with its items.
#[derive(Debug)]
pub(crate) struct Common {
    seed: u64,
    parts: Vec<Arc<Script>>,
    /// Whether the step is split into these parts. If not there is only one.
    is_split: bool,
    /// Whether a function works on whole chunks.
    has_prices: bool,
    /// Whether the source is like one of the crate.
    ours: bool,
    calls: AtomicUsize,
    stop: Arc<Notify>,
}

impl Common {
    fn new(random: &mut Random, seed: u64, fatal: bool) -> Self {
        let is_split = random.one_in(2);
        let parts = if is_split { 1 + random.below(5) } else { 1 };
        let calm = random.one_in(4);
        let script = |_| Arc::new(Script::new(random, calm, fatal));
        Common {
            seed,
            parts: (0..parts).map(script).collect(),
            is_split,
            has_prices: random.one_in(3),
            ours: random.one_in(2),
            calls: AtomicUsize::new(0),
            stop: Arc::default(),
        }
    }

    fn name(&self) -> String {
        format!("random {}", self.seed)
    }

    /// The next start begins. Returns how busy everybody is now.
    fn begin(&self) -> Vec<Vec<Busy>> {
        self.calls.store(0, Relaxed);
        for part in &self.parts {
            part.start.fetch_add(1, Relaxed);
        }
        self.parts.iter().map(|part| part.busy()).collect()
    }

    fn job(&self, setting: &Setting) -> Job {
        let stop = Arc::clone(&self.stop);
        let job = Job::new(self.name(), "1").seed(self.seed);
        // Nobody gives up because too many were busy, so that an item has to be to blame if a step ends.
        let job = job
            .patience(Duration::from_secs(3000))
            .pauses(setting.pauses.clone());
        job.stop_on(async move { stop.notified().await })
    }

    /// The function that writes or sends is called. With some plans the start is asked to stop then.
    fn called(&self, plan: &Plan) {
        let calls = self.calls.fetch_add(1, Relaxed) + 1;
        if plan.stop.is_some_and(|stop| calls >= stop) {
            self.stop.notify_one();
        }
    }

    /// The row about an item. No other case has the same one. `marked` is for what the model wants to know about it.
    fn row(&self, part: usize, item: i64, marked: bool) -> i64 {
        let case = self.seed as i64 * 2 * PARTS * ITEMS;
        case + 2 * (part as i64 * ITEMS + item) + i64::from(marked)
    }

    /// Whether the functions of this start can leave an item out.
    fn can_leave_out(&self, part: usize, item: i64) -> bool {
        let its = self.parts[part].of(item);
        let is_later = self.parts[part].start.load(Relaxed) > 1;
        its.what == What::LeftOut || its.left_out_later && is_later
    }

    /// Whether everything that was set aside in the last start could be: each item for a reason, with the right text, and not
    /// more of them than the plan allows. `what` says what is the matter with an item.
    fn look_at_rejects(
        &self,
        plan: &Plan,
        before: &Seen,
        now: &Seen,
        what: impl Fn(usize, i64) -> What,
    ) -> Result<(), Wrong> {
        for ((part, item), reject) in &now.gone {
            if before.gone.contains_key(&(*part, *item)) {
                continue;
            }
            let wrong = |what: &str| Err(format!("({part}, {item}) {what}: {reject:?}"));
            let (what, busy) = (what(*part, *item), before.busy[*part][*item as usize]);
            if reject.kind != "doubt" {
                if !plan.allows(&reject.kind, what, busy, self.has_prices) {
                    return wrong("was set aside for no reason");
                }
                let aside = now.aside(*part, *item);
                if plan.is_too_many(*item as usize, aside, true, false) {
                    return wrong("is one too many");
                }
            }
            if reject.item != plan.text(reject) {
                return wrong("has another text than it should");
            }
        }
        // Parts beside each other only know of each other's items once these are saved.
        let (all, aside) = (plan.of_all.unwrap_or(u64::MAX), |seen: &Seen| {
            (0..self.parts.len())
                .map(|part| seen.aside(part, ITEMS))
                .sum::<u64>()
        });
        if plan.workers == 1 && aside(now) > all.max(aside(before)) {
            return Err(format!("{} were set aside in all parts", aside(now)));
        }
        Ok(())
    }
}

impl fmt::Display for Common {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Common {
            is_split,
            has_prices,
            ours,
            ..
        } = self;
        writeln!(
            f,
            "is_split {is_split}, has_prices {has_prices}, ours {ours}"
        )?;
        for (part, script) in self.parts.iter().enumerate() {
            writeln!(f, "part {part}, away {}", script.away.left())?;
            for (at, item) in script.items.iter().enumerate() {
                writeln!(f, "    {at}: {item}")?;
            }
        }
        Ok(())
    }
}

/// The counts that a step should have.
fn counts(read: u64, written: u64, rejected: u64, in_doubt: u64) -> Counts {
    let mut counts = Counts::default();
    (counts.read, counts.written) = (read, written);
    (counts.rejected, counts.in_doubt) = (rejected, in_doubt);
    counts
}

/// Runs something until it returns, or for so many polls.
async fn polled<F: Future>(work: F, polls: Option<usize>) -> Option<F::Output> {
    let mut work = pin!(work);
    let mut left = polls.unwrap_or(usize::MAX);
    let polled = std::future::poll_fn(|cx| {
        if left == 0 {
            return Poll::Ready(None);
        }
        left -= 1;
        work.as_mut().poll(cx).map(Some)
    });
    polled.await
}
