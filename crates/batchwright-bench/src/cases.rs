//! What is measured: the same work, once by hand and once as a job.

use crate::db::{Db, Hand, REFUSED, Row};
use batchwright::store::{Fut, Store};
use batchwright::{BoxError, Cx, Doubt, Job, Progress, Result, csv, list};
use batchwright_testkit::around::{Around, Hook};
use futures_util::future::try_join_all;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use serde::Serialize;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tokio::time::sleep;

/// How many rows a transaction has.
const CHUNK: usize = 1000;
/// How long the service takes for a call.
const SERVICE: Duration = Duration::from_millis(20);
/// How many calls are made at the same time, and how many of them are noted together.
const CALLS: usize = 20;
const NOTED: usize = 100;
/// Into how many pieces a file is cut. All of them are read at the same time.
const PIECES: usize = 4;
/// On how many parts is worked at the same time.
const PARTS: usize = 8;

/// One thing that is done in both ways.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Case {
    Load,
    Copy,
    Pieces,
    Bad,
    Send,
    Parts,
    Watch,
    History,
}

impl Case {
    pub const ALL: [Case; 8] = [
        Case::Load,
        Case::Copy,
        Case::Pieces,
        Case::Bad,
        Case::Send,
        Case::Parts,
        Case::Watch,
        Case::History,
    ];

    /// How it is called on the command line.
    pub fn name(self) -> String {
        format!("{self:?}").to_lowercase()
    }

    /// Whether a job is compared with the same job without one thing. There is no loop by hand then.
    pub fn is_about_one_thing(self) -> bool {
        matches!(self, Case::Watch | Case::History)
    }
}

/// How much there is to do.
#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    /// The rows of the file and of the table that is copied.
    pub rows: i64,
    /// The rows of the file with bad ones. The database refuses one in a thousand.
    pub with_bad: i64,
    pub calls: i64,
    pub parts: i64,
}

impl Sizes {
    /// So that each of them takes about a second, and nothing that happens once counts for much.
    pub const USUAL: Sizes = Sizes {
        rows: 400_000,
        with_bad: 20_000,
        calls: 2000,
        parts: 2000,
    };

    /// What the results call it.
    pub fn words(&self, case: Case) -> String {
        let count = |n: i64| match n {
            1000.. => format!("{},{:03}", n / 1000, n % 1000),
            _ => n.to_string(),
        };
        let rows = count(self.rows);
        match case {
            Case::Load => format!("{rows} rows of a file"),
            Case::Copy => format!("{rows} rows of another table"),
            Case::Pieces => format!("the same file in {PIECES} pieces at the same time"),
            Case::Bad => format!(
                "{} rows of a file, of which the database refuses one in a thousand",
                count(self.with_bad)
            ),
            Case::Send => format!(
                "{} calls that take {} ms, {CALLS} at the same time",
                count(self.calls),
                SERVICE.as_millis()
            ),
            Case::Parts => format!(
                "{} parts with a row each, {PARTS} at the same time",
                count(self.parts)
            ),
            Case::Watch => format!("`Job::watch`, {rows} rows of a file"),
            Case::History => format!("the history of the steps, {rows} rows of a file"),
        }
    }

    /// How many transactions come one after the other. Where several are at work at the same time, each of these has its own.
    pub fn chunks(&self, case: Case) -> i64 {
        let chunks = self.rows / CHUNK as i64;
        match case {
            Case::Bad => self.with_bad / CHUNK as i64,
            Case::Send => self.calls / NOTED as i64,
            Case::Parts => self.parts / PARTS as i64,
            Case::Pieces => chunks / PIECES as i64,
            _ => chunks,
        }
    }
}

/// Everything that is there before the clock starts.
pub struct Bench<D: Db> {
    db: D,
    sizes: Sizes,
    folder: PathBuf,
    /// The connections of the loops.
    hands: Vec<D::Hand>,
    /// How many jobs there were. Each of them is a run of its own.
    jobs: u64,
    /// How often the service was called.
    called: AtomicI64,
}

/// Hands on what starts write into the history, or forgets it. Both go around the store, so that this is all in which they differ.
#[derive(Debug, Clone)]
struct History {
    is_kept: bool,
}

impl Hook for History {
    fn keeps_history(&self) -> bool {
        self.is_kept
    }

    fn call<'a, T: Send + 'a>(&'a self, _: &'static str, call: Fut<'a, T>) -> Fut<'a, T> {
        call
    }
}

/// The good rows of a file, and the bad ones if it has some.
fn row(id: i64, has_bad: bool) -> Row {
    let amount = match has_bad && id % 1000 == 500 {
        true => REFUSED,
        false => id * 7 % 100_000,
    };
    Row { id, amount }
}

fn write_file(path: &Path, rows: i64, has_bad: bool) -> io::Result<()> {
    let mut text = String::from("id,amount\n");
    for id in 1..=rows {
        let Row { id, amount } = row(id, has_bad);
        let _ = writeln!(text, "{id},{amount}");
    }
    std::fs::write(path, text)
}

impl<D: Db> Bench<D> {
    pub async fn new(db: D, sizes: Sizes) -> Result<Self> {
        // The tests for all databases are one process.
        static FOLDERS: AtomicU32 = AtomicU32::new(0);
        let (process, number) = (std::process::id(), FOLDERS.fetch_add(1, Relaxed));
        let folder = format!("batchwright-bench-{process}-{number}");
        let folder = std::env::temp_dir().join(folder);
        std::fs::create_dir_all(&folder)?;
        write_file(&folder.join("rows.csv"), sizes.rows, false)?;
        write_file(&folder.join("bad.csv"), sizes.with_bad, true)?;
        let source: Vec<_> = (1..=sizes.rows).map(|id| row(id, false)).collect();
        db.prepare(&source).await?;
        let mut hands = vec![];
        for _ in 0..PIECES.max(PARTS) {
            hands.push(db.hand().await?);
        }
        Ok(Bench {
            db,
            sizes,
            folder,
            hands,
            jobs: 0,
            called: AtomicI64::new(0),
        })
    }

    /// Does this once, by hand or as a job, and returns how long it took. Both have to leave the same behind.
    pub async fn measure(&mut self, case: Case, is_job: bool) -> Result<Duration> {
        self.db.clear().await?;
        self.called.store(0, Relaxed);
        self.jobs += 1;
        let began = Instant::now();
        match is_job {
            true => self.job(case).await?,
            false => self.by_hand(case).await?,
        }
        let took = began.elapsed();
        let (all, has_bad) = match case {
            Case::Bad => (self.sizes.with_bad, true),
            Case::Send => (0, false),
            Case::Parts => (self.sizes.parts, false),
            _ => (self.sizes.rows, false),
        };
        let good = (1..=all).map(|id| row(id, has_bad));
        let good = good.filter(|row| row.amount != REFUSED);
        let want = good.fold((0, 0), |(n, sum), row| (n + 1, sum + row.amount));
        let called = self.called.load(Relaxed);
        let calls = if case == Case::Send {
            self.sizes.calls
        } else {
            0
        };
        let there = self.db.written().await?;
        if (there, called) != (want, calls) {
            let what = format!("{case:?} has written {there:?} and called {called} times");
            return Err(format!("{what}, and not {want:?} and {calls}, as a job: {is_job}").into());
        }
        // The tables of the engine would grow otherwise.
        self.db.store().delete(Duration::ZERO).await?;
        Ok(took)
    }

    async fn call(&self) -> Result<()> {
        sleep(SERVICE).await;
        self.called.fetch_add(1, Relaxed);
        Ok(())
    }

    fn rows_file(&self) -> PathBuf {
        self.folder.join("rows.csv")
    }

    fn bad_file(&self) -> PathBuf {
        self.folder.join("bad.csv")
    }

    async fn job(&self, case: Case) -> Result<()> {
        let job = Job::new("bench", self.jobs);
        match case {
            Case::Watch => {}
            Case::History => return self.start(&self.around(true), job, case).await,
            _ => return self.start(self.db.store(), job, case).await,
        }
        // What a program would do with it: add the numbers to some counters.
        let counters: Arc<[AtomicU64; 4]> = Arc::default();
        let mine = Arc::clone(&counters);
        let job = job.watch(move |progress: &Progress| {
            let counts = progress.counts;
            let all = [
                counts.read,
                counts.written,
                counts.rejected,
                progress.times.write.as_micros() as u64,
            ];
            for (counter, more) in mine.iter().zip(all) {
                counter.fetch_add(more, Relaxed);
            }
        });
        self.start(self.db.store(), job, case).await?;
        match counters[1].load(Relaxed) == self.sizes.rows as u64 {
            true => Ok(()),
            false => Err("the job has not told of all its rows".into()),
        }
    }

    fn around(&self, is_kept: bool) -> Around<D::Store, History> {
        Around::new(self.db.store().clone(), History { is_kept })
    }

    async fn start<S>(&self, store: &S, job: Job, case: Case) -> Result<()>
    where
        S: Store<Tx = D::Tx> + Clone,
    {
        let db = &self.db;
        let insert = async |tx: &mut D::Tx, rows: &[Row]| db.insert(D::link(tx), rows).await;
        let file = csv::<Row>(self.rows_file());
        let work = async |cx: Cx<D::Tx>| {
            let step = cx.step("step");
            match case {
                Case::Load | Case::Watch | Case::History => {
                    step.read(file).chunks(CHUNK).write(insert).await?
                }
                Case::Copy => step.read(db.rows()).chunks(CHUNK).write(insert).await?,
                Case::Pieces => {
                    let parts = step.parts(async || file.pieces(PIECES).await);
                    let each = parts.each(PIECES, async |part, piece| {
                        let rows = part.read(file.piece(&piece)).chunks(CHUNK);
                        rows.write(insert).await.map(drop)?;
                        Ok(())
                    });
                    each.await?
                }
                Case::Bad => {
                    let rows = step.read(csv::<Row>(self.bad_file())).chunks(CHUNK);
                    rows.max_rejects(u64::MAX).write(insert).await?
                }
                Case::Send => {
                    let calls = step.read(list("calls", (1..=self.sizes.calls).collect()));
                    let calls = calls.at_once(CALLS).chunks(NOTED);
                    let call = async |_: &i64, _again| self.call().await;
                    calls.send_one(Doubt::Record, call).await?
                }
                Case::Parts => {
                    let parts = step.parts(async || Ok((1..=self.sizes.parts).collect()));
                    let each = parts.each(PARTS, async |part, id: i64| {
                        part.tx(async |tx| insert(tx, &[row(id, false)]).await)
                            .await?;
                        Ok(())
                    });
                    each.await?
                }
            };
            Ok(())
        };
        let _report = job.run(store, work).await?;
        Ok(())
    }

    async fn by_hand(&mut self, case: Case) -> Result<()> {
        match case {
            Case::Watch => {
                let job = Job::new("bench", self.jobs);
                return self.start(self.db.store(), job, case).await;
            }
            Case::History => {
                let job = Job::new("bench", self.jobs);
                return self.start(&self.around(false), job, case).await;
            }
            Case::Pieces => return self.pieces_by_hand().await,
            Case::Parts => return self.parts_by_hand().await,
            _ => {}
        }
        let mut hand = self.hands.pop().expect("there are some");
        let done = match case {
            Case::Load => {
                let mut reader = ::csv::Reader::from_path(self.rows_file())?;
                load(&self.db, &mut hand, reader.deserialize(), "load").await
            }
            Case::Copy => self.copy_by_hand(&mut hand).await,
            Case::Bad => self.bad_by_hand(&mut hand).await,
            _ => self.send_by_hand(&mut hand).await,
        };
        self.hands.push(hand);
        done
    }

    async fn copy_by_hand(&self, hand: &mut D::Hand) -> Result<()> {
        let db = &self.db;
        let mut last = db.saved(hand.link(), "copy").await?;
        loop {
            let chunk = db.page(last, CHUNK).await?;
            let Some(row) = chunk.last() else {
                return Ok(());
            };
            last = row.id;
            hand.begin().await?;
            db.insert(hand.link(), &chunk).await?;
            db.save(hand.link(), "copy", last).await?;
            hand.commit().await?;
        }
    }

    async fn bad_by_hand(&self, hand: &mut D::Hand) -> Result<()> {
        let mut at = self.db.saved(hand.link(), "bad").await?;
        let mut reader = ::csv::Reader::from_path(self.bad_file())?;
        let mut rows = reader.deserialize::<Row>().skip(at as usize);
        loop {
            let chunk: Vec<_> = rows.by_ref().take(CHUNK).collect::<Result<_, _>>()?;
            if chunk.is_empty() {
                return Ok(());
            }
            at += chunk.len() as i64;
            self.db.insert_good(hand, &chunk, at).await?;
        }
    }

    async fn send_by_hand(&self, hand: &mut D::Hand) -> Result<()> {
        let db = &self.db;
        let mut at = db.saved(hand.link(), "sent").await?;
        while at < self.sizes.calls {
            let to = self.sizes.calls.min(at + NOTED as i64);
            // Without this nobody could tell after a crash which of them may have gone out.
            hand.begin().await?;
            db.save(hand.link(), "sending", to).await?;
            hand.commit().await?;
            let calls = stream::iter(at..to).map(|_| self.call());
            calls.buffer_unordered(CALLS).try_collect::<()>().await?;
            at = to;
            hand.begin().await?;
            db.save(hand.link(), "sent", at).await?;
            hand.commit().await?;
        }
        Ok(())
    }

    /// Each piece has a connection and a task of its own.
    async fn pieces_by_hand(&mut self) -> Result<()> {
        let path = self.rows_file();
        let mut pieces = JoinSet::new();
        for (from, to) in cut(&path)? {
            let (db, path) = (self.db.clone(), path.clone());
            let mut hand = self.hands.pop().expect("there is one for each");
            pieces.spawn(async move {
                let mut file = File::open(path)?;
                file.seek(SeekFrom::Start(from))?;
                let mut reader = ::csv::ReaderBuilder::new();
                let reader = reader.has_headers(false).from_reader(file.take(to - from));
                let name = format!("piece from {from}");
                load(&db, &mut hand, reader.into_deserialize(), &name).await?;
                Ok::<_, BoxError>(hand)
            });
        }
        while let Some(hand) = pieces.join_next().await {
            self.hands.push(hand??);
        }
        Ok(())
    }

    /// Each connection takes the next part.
    async fn parts_by_hand(&mut self) -> Result<()> {
        let (db, next, all) = (&self.db, AtomicI64::new(1), self.sizes.parts);
        let next = &next;
        let hands = self.hands.iter_mut().take(PARTS);
        let work = hands.map(|hand| async move {
            loop {
                let id = next.fetch_add(1, Relaxed);
                if id > all {
                    return Ok::<_, BoxError>(());
                }
                hand.begin().await?;
                db.insert(hand.link(), &[row(id, false)]).await?;
                db.save(hand.link(), &format!("part {id}"), 1).await?;
                hand.commit().await?;
            }
        });
        try_join_all(work).await?;
        Ok(())
    }
}

impl<D: Db> Drop for Bench<D> {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

/// The loop that somebody writes who knows that it can be killed: in each transaction there is how far it has come.
async fn load<D: Db>(
    db: &D,
    hand: &mut D::Hand,
    rows: impl Iterator<Item = Result<Row, ::csv::Error>>,
    what: &str,
) -> Result<()> {
    let mut at = db.saved(hand.link(), what).await?;
    let mut rows = rows.skip(at as usize);
    loop {
        let chunk: Vec<_> = rows.by_ref().take(CHUNK).collect::<Result<_, _>>()?;
        if chunk.is_empty() {
            return Ok(());
        }
        at += chunk.len() as i64;
        hand.begin().await?;
        db.insert(hand.link(), &chunk).await?;
        db.save(hand.link(), what, at).await?;
        hand.commit().await?;
    }
}

/// Where the pieces of a file begin and end. Each begins behind the end of a line, which is where a row begins, because this file has
/// no quotes.
fn cut(path: &Path) -> io::Result<Vec<(u64, u64)>> {
    let mut file = BufReader::new(File::open(path)?);
    let length = file.get_ref().metadata()?.len();
    let mut cuts = vec![];
    for piece in 0..PIECES as u64 {
        file.seek(SeekFrom::Start(length * piece / PIECES as u64))?;
        file.skip_until(b'\n')?;
        cuts.push(file.stream_position()?);
    }
    cuts.push(length);
    Ok(cuts.windows(2).map(|cut| (cut[0], cut[1])).collect())
}
