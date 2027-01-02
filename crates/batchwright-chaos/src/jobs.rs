//! The jobs, and the process that runs one of them.

use crate::db::Db;
use crate::mongo::Mongodb;
use crate::mysql::MySql;
use crate::plan::{Case, Fate, Into, Kind, Manner, REFUSED, Row, Trouble, Way};
use crate::postgres::Postgres;
use crate::receiver;
use crate::relay::Protocol;
use crate::trace::{LOG, chain};
use batchwright::{
    Counts, Cx, Doubt, Error, Job, Keep, OutFile, Part, Reading, Result, Source, csv, csv_line,
    not_sent, pages, passing,
};
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::sleep;

/// How long a start tries again when the database cannot be reached.
pub const PATIENCE: Duration = Duration::from_secs(15);
/// How long a part can go without saving anything. A connection that says nothing any more is only
/// noticed after this, if a function of the job waits for it.
pub const STALL_LIMIT: Duration = Duration::from_secs(8);

/// What the parent tells a process, as its only argument.
#[derive(Serialize, Deserialize)]
pub struct Work {
    pub url: String,
    pub case: Case,
    /// Which process of the case this is, counting from 0.
    pub who: usize,
    /// The file for [`Kind::Load`].
    pub file: PathBuf,
    /// The port of the receiver.
    pub receiver: u16,
}

/// What a process says when it ends.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Told {
    Completed {
        value: i64,
        already: bool,
        /// The name of each step, whether it is done, and how many rows were read, written,
        /// rejected and in doubt.
        steps: Vec<(String, bool, [u64; 4])>,
    },
    Failed {
        kind: String,
        error: String,
    },
}

/// Does the work, says how it ended, and ends.
pub fn main(work: Work) -> ExitCode {
    show_when_asked();
    let manner = work.case.manner(work.who);
    let mut runtime = match manner.threads {
        true => Builder::new_multi_thread(),
        false => Builder::new_current_thread(),
    };
    let runtime = runtime.enable_all().build().expect("a runtime");
    let told = match Protocol::of(&work.url) {
        Protocol::Mongodb => runtime.block_on(start::<Mongodb>(work, manner)),
        Protocol::Mysql => runtime.block_on(start::<MySql>(work, manner)),
        Protocol::Postgres => runtime.block_on(start::<Postgres>(work, manner)),
    };
    let told = told.unwrap_or_else(|error| Told::Failed {
        kind: format!("{:?}", error.downcast_ref::<Error>().map(Error::kind)),
        error: chain(&error),
    });
    LOG.begin("end", "").end(&told);
    println!(
        "told {}",
        serde_json::to_string(&told).expect("no odd keys")
    );
    match told {
        Told::Completed { .. } => ExitCode::SUCCESS,
        Told::Failed { .. } => ExitCode::FAILURE,
    }
}

/// Writes down what is going on whenever the parent asks with a signal. It has a thread of its own,
/// so that it also works when the others hang.
fn show_when_asked() {
    std::thread::spawn(|| {
        let runtime = Builder::new_current_thread().enable_io().build();
        runtime.expect("a runtime").block_on(async {
            let mut asked = signal(SignalKind::user_defined1()).expect("a signal");
            while asked.recv().await.is_some() {
                LOG.show();
            }
        });
    });
}

async fn start<D: Db>(work: Work, manner: Manner) -> Result<Told> {
    let name = format!("{}-{}", work.case.name, work.who);
    let db = D::connect(&work.url, &name).await?;
    let my = Hand {
        db: db.clone(),
        case: work.case,
        manner,
        who: work.who as i64,
        file: work.file,
        receiver: work.receiver,
        sends: AtomicU32::new(0),
    };
    let job = Job::new("chaos", &my.case.name)
        .params(&my.case.seed)
        .lease(Duration::from_millis(my.case.lease))
        .patience(PATIENCE)
        .stall_limit(STALL_LIMIT);
    let work = async |cx| match my.case.kind {
        Kind::Load { file } => load(cx, &my, file).await,
        Kind::Parts => parts(cx, &my).await,
        Kind::Send { resend, then, .. } => send(cx, &my, resend, then).await,
        Kind::Steps => steps(cx, &my).await,
    };
    let report = job.run(db.store(), work).await?;
    let steps = report.steps.into_iter().map(|step| {
        let Counts {
            read,
            written,
            rejected,
            in_doubt,
            ..
        } = step.counts;
        (step.name, step.done, [read, written, rejected, in_doubt])
    });
    Ok(Told::Completed {
        value: report.value,
        already: report.already_completed,
        steps: steps.collect(),
    })
}

/// What a job works with besides its `Cx`.
struct Hand<D> {
    db: D,
    case: Case,
    manner: Manner,
    who: i64,
    file: PathBuf,
    receiver: u16,
    /// How often something was sent.
    sends: AtomicU32,
}

/// The errors if sending goes wrong by itself.
pub const TROUBLE: [&str; 2] = [
    "the receiver is away",
    "the receiver did not say whether it worked",
];

/// The number that `what` in the table `once` has in every case that sums up at the end.
pub const TOTAL: i64 = 1;

/// The number of a part in the table `once` begins here.
pub const OF_PART: i64 = 100;

async fn load<D: Db>(cx: Cx<D::Tx>, my: &Hand<D>, file: bool) -> Result<i64> {
    let step = cx.step("load");
    match file {
        true => my.write(step.read(csv::<Row>(&my.file)), 0).await?,
        false => my.write(step.read(my.rows(0, my.case.rows)), 0).await?,
    };
    my.total(cx).await
}

async fn parts<D: Db>(cx: Cx<D::Tx>, my: &Hand<D>) -> Result<i64> {
    let work = async |part: Part<D::Tx>, (after, to): (i64, i64)| {
        let number = part.number() as i64;
        match my.case.way(number) {
            Way::Chunks => my
                .write(part.read(my.rows(after, to)), number)
                .await
                .map(drop),
            Way::Steps => {
                let to = part.step("end").run(async |again| {
                    my.outside(OF_PART + number, again).await?;
                    Ok(to)
                });
                let to = to.await?;
                let rows = part.step("load").read(my.rows(after, to));
                let written = my.write(rows, number).await?;
                let sum = async |tx: &mut D::Tx| {
                    my.once(tx, OF_PART + number, written.written as i64).await
                };
                part.step("note").tx(sum).await?;
                Ok(())
            }
            Way::AtOnce => {
                let all = async |tx: &mut D::Tx| {
                    let (mut last, mut rows) = (after, vec![]);
                    loop {
                        let page = my.db.page(last, to).await?;
                        let Some((id, _)) = page.last() else { break };
                        last = *id;
                        let goes = |row: &Row| matches!(my.case.fate(row.0), Fate::Goes(_));
                        rows.extend(page.into_iter().filter(goes).map(|(id, n)| (id, n * 2)));
                    }
                    my.insert(tx, &rows).await?;
                    my.once(tx, OF_PART + number, rows.len() as i64).await
                };
                part.tx(all).await?;
                Ok(())
            }
        }
    };
    let split = async || Ok(my.split().await);
    cx.step("parts")
        .parts(split)
        .each(my.manner.parts_at_once, work)
        .await?;
    my.total(cx).await
}

async fn send<D: Db>(cx: Cx<D::Tx>, my: &Hand<D>, resend: bool, then: bool) -> Result<i64> {
    let doubt = if resend { Doubt::Resend } else { Doubt::Record };
    let counts = if my.case.parts == 1 {
        let rows = cx.step("send").read(my.rows(0, my.case.rows));
        my.send_all(rows, doubt, then).await?
    } else {
        let split = async || Ok(my.split().await);
        let step = cx.step("send").parts(split);
        let each = step.each(
            my.manner.parts_at_once,
            async |part, (after, to): (i64, i64)| {
                my.send_all(part.read(my.rows(after, to)), doubt, then)
                    .await
                    .map(drop)
            },
        );
        each.await?
    };
    let sent = (counts.written + counts.in_doubt) as i64;
    let total = cx.step("total").tx(async |tx| {
        my.once(tx, TOTAL, sent).await?;
        Ok(sent)
    });
    Ok(total.await?)
}

pub const HEADER: &str = "id,n\n";

/// The last line of a file.
pub fn footer(counts: Counts) -> String {
    format!("total,{} of {}\n", counts.written, counts.read)
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut packed = GzEncoder::new(vec![], Compression::fast());
    packed.write_all(bytes)?;
    Ok(packed.finish()?)
}

/// What is in a file that the job has written.
pub fn text_of(case: &Case, path: &Path) -> Result<String> {
    let (bytes, mut text) = (std::fs::read(path)?, String::new());
    match case.into {
        Into::Packed => MultiGzDecoder::new(&bytes[..]).read_to_string(&mut text)?,
        _ => (&bytes[..]).read_to_string(&mut text)?,
    };
    Ok(text)
}

/// What a step makes of the value of the one before.
pub fn next(value: i64, step: i64) -> i64 {
    value * 31 % 1_000_003 + step
}

/// The steps that are not among the numbered ones.
pub const LEFT: i64 = 1001;
pub const RIGHT: i64 = 1002;

/// Which of the numbered steps are `.run`. The others are `.tx`.
pub fn is_run(step: i64) -> bool {
    step % 3 == 0
}

async fn steps<D: Db>(cx: Cx<D::Tx>, my: &Hand<D>) -> Result<i64> {
    let mut value = 0;
    for i in 0..my.case.rows {
        let step = cx.step(format!("step {i}"));
        let new = next(value, i);
        let ran = async |again| {
            my.outside(i, again).await?;
            Ok(new)
        };
        let done = async |tx: &mut D::Tx| {
            my.once(tx, i, new).await?;
            Ok(new)
        };
        value = match is_run(i) {
            true => step.run(ran).await?,
            false => step.tx(done).await?,
        };
    }
    let left = cx.step("left").tx(async |tx| {
        my.once(tx, LEFT, value).await?;
        Ok(value)
    });
    let right = cx.step("right").run(async |again| {
        my.outside(RIGHT, again).await?;
        Ok(value)
    });
    let (left, right) = tokio::try_join!(left, right)?;
    Ok(left + right)
}

impl<D: Db> Hand<D> {
    /// Rows of the source, without the first number.
    fn rows(&self, after: i64, to: i64) -> impl Source<Item = Row, Position = i64> + use<D> {
        let db = self.db.clone();
        let fetch = move |last: Option<i64>| {
            let (db, after) = (db.clone(), last.unwrap_or(after));
            async move {
                let going = LOG.begin("read", format_args!("after {after} up to {to}"));
                let page = db.page(after, to).await;
                going.end(page.as_ref().map(Vec::len));
                page
            }
        };
        pages("id", fetch, |row: &Row| row.0)
    }

    /// Takes a while, so that something can happen meanwhile.
    async fn split(&self) -> Vec<(i64, i64)> {
        let going = LOG.begin("splitting", self.case.parts);
        sleep(Duration::from_millis(20)).await;
        going.end("");
        self.case.ranges()
    }

    async fn pause(&self) {
        sleep(Duration::from_millis(self.manner.pause)).await;
    }

    /// What the job makes of a row.
    async fn turn(&self, (id, n): Row) -> Result<Option<Row>> {
        if id % 16 == 0 {
            sleep(Duration::from_millis(1)).await;
        }
        match self.case.fate(id) {
            Fate::Goes(_) => Ok(Some((id, n * 2))),
            Fate::LeftOut => Ok(None),
            Fate::Bad("write") => Ok(Some((id, REFUSED))),
            Fate::Bad(_) => Err(format!("row {id} is a bad one"))?,
        }
    }

    /// `part` says which file the rows go into, if they go into one.
    async fn write<S>(&self, rows: Reading<D::Tx, S, Keep>, part: i64) -> Result<Counts>
    where
        S: Source<Item = Row, Position: Clone + 'static, Reader: 'static>,
    {
        match self.manner.ahead {
            0 => self.write_all(rows, part).await,
            n => self.write_all(rows.ahead(n).compute(2, Ok), part).await,
        }
    }

    async fn write_all<S>(&self, rows: Reading<D::Tx, S, Keep>, part: i64) -> Result<Counts>
    where
        S: Source<Item = Row>,
    {
        let rows = rows
            .chunks(self.manner.chunk)
            .at_once(self.manner.at_once)
            .max_rejects(self.case.rows as u64)
            .filter_map(async |row| self.turn(row).await);
        if self.case.into != Into::Table {
            let lines = rows.map(async |row| csv_line(&row));
            return Ok(lines.write_to(self.out(part)).await?);
        }
        if self.case.each {
            let write = async |tx: &mut D::Tx, rows: &[Row]| {
                let is_good = |row: &Row| row.1 != REFUSED;
                let good: Vec<_> = rows.iter().copied().filter(is_good).collect();
                if !good.is_empty() {
                    self.insert(tx, &good).await?;
                }
                let result = |row: &Row| match is_good(row) {
                    true => Ok(()),
                    false => Err(format!("row {} is refused", row.0).into()),
                };
                Ok(rows.iter().map(result).collect())
            };
            return Ok(rows.write_each(write).await?);
        }
        let write = async |tx: &mut D::Tx, rows: &[Row]| self.insert(tx, rows).await;
        Ok(rows.write(write).await?)
    }

    fn out(&self, part: i64) -> OutFile {
        let path = self.file.with_file_name(self.case.file_of(part));
        let (pause, is_packed) = (self.manner.pause, self.case.into == Into::Packed);
        let file = OutFile::new(path).header(HEADER).footer(footer);
        // The bytes of each save pass here, also if nothing is packed. So something can happen right before they are written.
        file.pack(move |bytes| {
            let going = LOG.begin("write", format_args!("{} bytes", bytes.len()));
            std::thread::sleep(Duration::from_millis(pause));
            let packed = if is_packed {
                gzip(bytes)
            } else {
                Ok(bytes.to_vec())
            };
            going.end(packed.as_ref().map(Vec::len));
            packed
        })
    }

    async fn insert(&self, tx: &mut D::Tx, rows: &[Row]) -> Result<()> {
        let (first, last) = (rows.first(), rows.last());
        let going = LOG.begin("write", format_args!("{first:?} to {last:?}"));
        let written = self.db.insert(tx, &self.case.table("out"), rows).await;
        self.pause().await;
        going.end(&written);
        written
    }

    async fn total(&self, cx: Cx<D::Tx>) -> Result<i64> {
        let total = cx.step("total").tx(async |tx| {
            let in_files = self.sum_of_files()?;
            let sum = self.db.sum(tx, &self.case.table("out")).await? + in_files;
            self.once(tx, TOTAL, sum).await?;
            Ok(sum)
        });
        Ok(total.await?)
    }

    /// The sum of what this job has written into files. Each of them is there, because the steps before are done.
    fn sum_of_files(&self) -> Result<i64> {
        let parts = match self.case.into {
            Into::Table => 0,
            _ => self.case.parts,
        };
        let mut sum = 0;
        for part in (0..parts).filter(|part| self.case.has_file(*part)) {
            let text = text_of(
                &self.case,
                &self.file.with_file_name(self.case.file_of(part)),
            )?;
            let rows = text.lines().skip(1).filter_map(|line| line.split_once(','));
            for (id, n) in rows {
                // The last line has no row.
                sum += id.parse::<i64>().map_or(Ok(0), |_| n.parse())?;
            }
        }
        Ok(sum)
    }

    /// Writes down that something was done that has to be done once.
    async fn once(&self, tx: &mut D::Tx, what: i64, n: i64) -> Result<()> {
        let going = LOG.begin("write", format_args!("once {what}: {n}"));
        let table = self.case.table("once");
        let written = self.db.insert(tx, &table, &[(what, n)]).await;
        self.pause().await;
        going.end(&written);
        written
    }

    /// Writes down that something was done outside of a transaction.
    async fn outside(&self, what: i64, again: bool) -> Result<()> {
        let going = LOG.begin("run", format_args!("{what}, again {again}"));
        let call = (what, receiver::mark(self.who, again));
        let added = self.db.add(&self.case.table("calls"), &[call]).await;
        self.pause().await;
        going.end(&added);
        added
    }

    async fn send_all<S>(
        &self,
        rows: Reading<D::Tx, S, Keep>,
        doubt: Doubt,
        then: bool,
    ) -> Result<Counts>
    where
        S: Source<Item = Row, Position: Clone + 'static, Reader: 'static>,
    {
        match self.manner.ahead {
            0 => self.send_rows(rows, doubt, then).await,
            n => self.send_rows(rows.ahead(n), doubt, then).await,
        }
    }

    async fn send_rows<S>(
        &self,
        rows: Reading<D::Tx, S, Keep>,
        doubt: Doubt,
        then: bool,
    ) -> Result<Counts>
    where
        S: Source<Item = Row>,
    {
        let rows = rows
            .chunks(self.manner.chunk)
            .at_once(self.manner.at_once)
            .max_rejects(self.case.rows as u64)
            .filter_map(async |row| self.turn(row).await);
        let table = self.case.table("told");
        let note = async |tx: &mut D::Tx, rows: Vec<Row>| {
            let going = LOG.begin("write", format_args!("told {} rows", rows.len()));
            let written = self.db.insert(tx, &table, &rows).await;
            going.end(&written);
            written
        };
        if self.case.each {
            let send = async |rows: &[Row], again: bool| self.send_each(rows, again).await;
            if !then {
                return Ok(rows.send_each(doubt, send).await?);
            }
            let note = async |tx: &mut D::Tx, rows: &[(Row, Option<()>)]| {
                let told = rows
                    .iter()
                    .map(|((id, _), sent)| (*id, i64::from(sent.is_some())));
                note(tx, told.collect()).await
            };
            return Ok(rows.send_each_then(doubt, send, note).await?);
        }
        let send = async |rows: &[Row], again: bool| self.send(rows, again).await;
        if !then {
            return Ok(rows.send(doubt, send).await?);
        }
        let note = async |tx: &mut D::Tx, rows: &[Row], sent: Option<&()>| {
            let sent = i64::from(sent.is_some());
            note(tx, rows.iter().map(|(id, _)| (*id, sent)).collect()).await
        };
        Ok(rows.send_then(doubt, send, note).await?)
    }

    async fn send(&self, rows: &[Row], again: bool) -> Result<()> {
        match self.trouble() {
            None => self.deliver(rows, again).await,
            Some(Trouble::NotSent) => {
                self.deliver(&[], again).await?;
                Err(not_sent(TROUBLE[0]))
            }
            Some(Trouble::NoAnswer) => {
                self.deliver(rows, again).await?;
                Err(TROUBLE[1])?
            }
        }
    }

    /// Here every second row suffers from it, and may go out again at once if the receiver does not have it or may get it
    /// twice.
    async fn send_each(&self, rows: &[Row], again: bool) -> Result<Vec<Result<()>>> {
        let trouble = self.trouble();
        let is_fine = |at: usize| trouble.is_none() || at.is_multiple_of(2);
        let arrives = |at: usize| is_fine(at) || trouble == Some(Trouble::NoAnswer);
        let arrive = rows.iter().enumerate().filter(|(at, _)| arrives(*at));
        let arrive: Vec<_> = arrive.map(|(_, row)| *row).collect();
        self.deliver(&arrive, again).await?;
        let result = |at| match trouble {
            _ if is_fine(at) => Ok(()),
            Some(Trouble::NotSent) => Err(passing(not_sent(TROUBLE[0]))),
            _ => Err(passing(TROUBLE[1])),
        };
        Ok((0..rows.len()).map(result).collect())
    }

    /// What goes wrong by itself with this call.
    fn trouble(&self) -> Option<Trouble> {
        let turn = self.sends.fetch_add(1, Relaxed) + 1;
        let trouble = self.manner.trouble.filter(|(when, _)| *when == turn);
        trouble.map(|(_, trouble)| trouble)
    }

    async fn deliver(&self, rows: &[Row], again: bool) -> Result<()> {
        let (first, last) = (rows.first(), rows.last());
        let what = format_args!("{first:?} to {last:?}, again {again}").to_string();
        let going = LOG.begin("send", what);
        self.pause().await;
        let sent = match self.case.kind {
            _ if rows.is_empty() => Ok(()),
            Kind::Send { table: true, .. } => {
                let calls: Vec<_> = rows
                    .iter()
                    .map(|(id, _)| (*id, receiver::mark(self.who, again)))
                    .collect();
                self.db.add(&self.case.table("calls"), &calls).await
            }
            _ => receiver::send(self.receiver, self.who, again, rows).await,
        };
        self.pause().await;
        going.end(&sent);
        sent
    }
}
