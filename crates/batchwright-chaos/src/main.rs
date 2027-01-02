//! Kills, freezes and cuts off real processes on real databases, and counts what is left.
//!
//! ```sh
//! batchwright-chaos <address> <first seed> <seconds> [<cases side by side> [<step> [files]]]
//! ```
//!
//! The address names a database that is only for this, such as
//! `postgres://postgres:secret@127.0.0.1:5432/chaos`, `mysql://root@127.0.0.1:3306/chaos` (also for MariaDB) or
//! `mongodb://127.0.0.1:27017/chaos?directConnection=true&replicaSet=rs`. The seed also decides about
//! the kind of job and of harm, see `Plan::new`: a step of 28 stays with the same ones. With `files` only those cases are played
//! whose jobs write files.
//!
//! Somebody can kill the server meanwhile and start it again. For that take the seeds 16 to 19 or 24 to 27 and a step of 28: with their
//! harm nobody expects the database to be there all the time.
//!
//! Files and logs go to the folder for temporary files (`TMPDIR`). Those of a case that went wrong
//! stay there, and its tables stay in the database. With 0 seconds only the case of the first seed is
//! played, and everything stays.

mod check;
mod db;
#[cfg(test)]
mod found;
mod jobs;
mod mongo;
mod mysql;
mod plan;
mod postgres;
mod receiver;
mod relay;
mod scene;
mod trace;

use batchwright::Result;
use db::{Db, insist};
use futures_util::stream::{self, StreamExt};
use plan::{Cut, Into, Plan};
use relay::Protocol;
use scene::{Failed, Signals, Story, Tools, play};
use std::collections::BTreeMap;
use std::process::ExitCode;
use std::sync::atomic::AtomicU32;
use std::time::{Duration, Instant};

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [worker, work] = &args[..]
        && worker == "worker"
    {
        return jobs::main(serde_json::from_str(work).expect("the parent wrote this"));
    }
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    match runtime.block_on(parent(&args)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("{}", trace::chain(&e));
            ExitCode::FAILURE
        }
    }
}

/// Returns whether everything was right.
async fn parent(args: &[String]) -> Result<bool> {
    let only_files = args.get(5).is_some_and(|what| what == "files");
    let (Some(url), true) = (
        args.first(),
        (3..=5).contains(&args.len()) || args.len() == 6 && only_files,
    ) else {
        Err(
            "batchwright-chaos <address> <first seed> <seconds> [<cases side by side> [<step> [files]]]",
        )?
    };
    let number = |at: usize, unless_given| -> Result<u64> {
        Ok(args.get(at).map_or(Ok(unless_given), |text| text.parse())?)
    };
    let (first, seconds) = (number(1, 0)?, number(2, 0)?);
    let (side_by_side, step) = (number(3, 6)?, number(4, 1)?);
    let seeds = Seeds {
        first,
        step,
        time: Duration::from_secs(seconds),
        side_by_side: side_by_side as usize,
        only_files,
    };
    match Protocol::of(url) {
        Protocol::Mongodb => all_cases::<mongo::Mongodb>(url, seeds).await,
        Protocol::Mysql => all_cases::<mysql::MySql>(url, seeds).await,
        Protocol::Postgres => all_cases::<postgres::Postgres>(url, seeds).await,
    }
}

struct Seeds {
    first: u64,
    step: u64,
    /// How long new cases begin.
    time: Duration,
    side_by_side: usize,
    /// Whether only jobs are played that write files.
    only_files: bool,
}

async fn all_cases<D: Db>(url: &str, seeds: Seeds) -> Result<bool> {
    let folder = std::env::temp_dir().join("batchwright-chaos");
    std::fs::create_dir_all(&folder)?;
    let tools = Tools {
        program: std::env::current_exe()?,
        folder,
        keep: seeds.time.is_zero(),
        ended_all: AtomicU32::new(0),
        signals: Signals::new()?,
    };
    let db = D::connect(url, "chaos").await?;
    insist(async || db.prepare().await).await?;

    let began = Instant::now();
    let tag = format!("{:x}", std::process::id());
    let case = |seed| {
        let (tools, db, tag) = (&tools, &db, &tag);
        async move {
            let plan = Plan::new(seed, tag);
            let began = Instant::now();
            let story = play(tools, db, url, &plan).await;
            (plan, story, began.elapsed())
        }
    };
    let seeds_in_time = (0..)
        .map(|n| seeds.first + n * seeds.step)
        .take_while(|seed| *seed == seeds.first || began.elapsed() < seeds.time)
        .filter(|seed| !seeds.only_files || Plan::new(*seed, "").case.into != Into::Table);
    let mut played = stream::iter(seeds_in_time)
        .map(case)
        .buffer_unordered(seeds.side_by_side);
    let mut total = Total::default();
    while let Some((plan, story, took)) = played.next().await {
        let story = story.unwrap_or_else(|e| {
            let mut none = Story::default();
            none.wrong.push(format!(
                "the case could not be played: {}",
                trace::chain(&e)
            ));
            none
        });
        total.add(&plan, story, took);
    }
    total.print(began.elapsed(), &tools);
    Ok(total.wrong_seeds.is_empty())
}

/// How often something was said.
#[derive(Default)]
struct Texts(BTreeMap<String, u32>);

impl Texts {
    /// Without the numbers, so that texts of the same kind count as one.
    fn add(&mut self, text: &str) {
        // MongoDB shows its whole answer after this.
        let text = text.split(", labels: ").next().unwrap_or(text);
        let text = text.replace(|c: char| c.is_ascii_digit(), "");
        *self.0.entry(text.chars().take(300).collect()).or_default() += 1;
    }

    /// The most frequent ones come first.
    fn print(&self) {
        let mut all: Vec<_> = self.0.iter().collect();
        all.sort_by_key(|(_, times)| std::cmp::Reverse(**times));
        for (text, times) in all {
            println!("  {times} times: {text}");
        }
    }
}

#[derive(Default)]
struct Total {
    cases: u32,
    processes: u32,
    kills: u32,
    freezes: u32,
    /// Before, after, late, without an answer, never, and before a dead connection.
    cuts: [u32; 6],
    ends: u32,
    silences: u32,
    outages: u32,
    unblocked: u32,
    /// Why starts failed.
    failed: Texts,
    wrong: Texts,
    wrong_seeds: Vec<u64>,
    longest: Duration,
}

impl Total {
    fn add(&mut self, plan: &Plan, story: Story, took: Duration) {
        println!(
            "{} seed {} ({:?} into {:?}, {:?}, {} at once): {} processes, {} kills, {} freezes, {} cut commits, {} ended, \
             {} silent, {} away, {} failed, {:.1} s",
            if story.wrong.is_empty() {
                "ok   "
            } else {
                "WRONG"
            },
            plan.case.seed,
            plan.case.kind,
            plan.case.into,
            plan.harm,
            plan.processes,
            story.processes,
            story.kills,
            story.freezes,
            story.cuts.len(),
            story.ends,
            story.silences,
            story.outages,
            story.failed.len(),
            took.as_secs_f64()
        );
        for wrong in &story.wrong {
            println!("      {wrong}");
            self.wrong.add(wrong);
        }
        if !story.wrong.is_empty() {
            println!("      its tables and logs begin with {}", plan.case.name);
            self.wrong_seeds.push(plan.case.seed);
        }
        self.cases += 1;
        self.processes += story.processes;
        self.kills += story.kills;
        self.freezes += story.freezes;
        for (_, cut) in &story.cuts {
            self.cuts[match cut {
                Cut::Before => 0,
                Cut::After => 1,
                Cut::Late(_) => 2,
                Cut::Mute => 3,
                Cut::Deaf => 4,
                Cut::Stall => 5,
            }] += 1;
        }
        self.ends += story.ends;
        self.silences += story.silences;
        self.outages += story.outages;
        self.unblocked += story.unblocked;
        for Failed { kind, error, .. } in &story.failed {
            self.failed.add(&format!("{kind} {error}"));
        }
        self.longest = self.longest.max(took);
    }

    fn print(&self, took: Duration, tools: &Tools) {
        let [before, after, late, mute, deaf, stall] = self.cuts;
        println!(
            "\n{} cases in {:.0} s, the longest took {:.1} s: {} processes, {} kills, {} freezes, {} cut commits \
             ({before} before, {after} after, {late} late, {mute} without an answer, {deaf} never, \
             {stall} before a dead connection), connections ended {} times, \
             {} times silent, {} times away, {} times unblocked, {} WRONG",
            self.cases,
            took.as_secs_f64(),
            self.longest.as_secs_f64(),
            self.processes,
            self.kills,
            self.freezes,
            self.cuts.iter().sum::<u32>(),
            self.ends,
            self.silences,
            self.outages,
            self.unblocked,
            self.wrong_seeds.len(),
        );
        println!("why starts failed:");
        self.failed.print();
        if !self.wrong_seeds.is_empty() {
            println!("what is wrong:");
            self.wrong.print();
            println!(
                "with the seeds {:?}. The logs are in {}",
                self.wrong_seeds,
                tools.folder.display()
            );
        }
    }
}
