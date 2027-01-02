//! Compares jobs with loops that do the same and were written by hand: with the same driver, the same statements and as many rows in
//! a transaction. The loops can go on after a crash as well, so they save how far they have come.
//!
//! ```sh
//! batchwright-bench <address> [--times 9] [--only load,copy] [--json <file>] [--history <file>]
//! ```
//!
//! The address is that of any database, such as `postgres://postgres:secret@127.0.0.1:5432/postgres`,
//! `mysql://root@127.0.0.1:3306/mysql` (also for MariaDB) or `mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs`. This
//! makes the database `batchwright_bench` on that server. For numbers that somebody reads the server has to wait for the disk at each
//! commit, as servers do unless told otherwise: `WAIT_FOR_DISK=1 tools/databases.sh` starts such ones.
//!
//! The job and the loop take turns, so that whatever else the computer does holds up both. This prints a table for the README, with
//! the middle one of the times, and between which two the middle half of them lies. With `--json` all single times go to a file. With
//! `--history` it fails if a job takes much longer than in the runs before, which are in that file, compared with the loop beside it.
//! Then it adds this run. With fewer than three before it nothing is too slow.
//!
//! On a quiet computer all cases with one database take some minutes, and some times as long on one whose disk is slow.

mod cases;
mod db;
mod history;
mod mongo;
mod mysql;
mod numbers;
mod postgres;

use batchwright::Result;
use cases::{Bench, Case, Sizes};
use db::Db;
use history::{History, TOO_MUCH};
use mongo::Mongodb;
use mysql::MySql;
use numbers::Spread;
use postgres::Postgres;
use serde::Serialize;
use std::path::PathBuf;
use std::process::ExitCode;

/// What one case has come to. All times are milliseconds.
#[derive(Debug, Serialize)]
struct Measured {
    case: Case,
    what: String,
    by_hand: Vec<f64>,
    job: Vec<f64>,
    /// How many times as long the job took as the loop right beside it.
    times_as_long: Spread,
    /// The same in the runs before, if there were enough of them.
    usual: Option<f64>,
    /// How much longer a transaction with its rows takes.
    more_per_chunk: f64,
}

#[derive(Debug, Serialize)]
struct Results {
    database: String,
    cases: Vec<Measured>,
}

struct Options {
    address: String,
    times: usize,
    only: Vec<Case>,
    json: Option<PathBuf>,
    history: Option<PathBuf>,
}

const USAGE: &str =
    "batchwright-bench <address> [--times 9] [--only load,copy] [--json <file>] [--history <file>]";

impl Options {
    fn read(args: impl Iterator<Item = String>) -> Result<Self> {
        let mut args = args.peekable();
        let mut options = Options {
            address: args.next().ok_or(USAGE)?,
            times: 9,
            only: Case::ALL.into(),
            json: None,
            history: None,
        };
        while let Some(name) = args.next() {
            let mut value = || args.next().ok_or(USAGE);
            match &*name {
                "--times" => options.times = value()?.parse()?,
                "--only" => {
                    let case = |name: &str| {
                        let all = Case::ALL.into_iter();
                        let mut found = all.filter(|case| case.name() == name);
                        found.next().ok_or(format!("there is no case {name}"))
                    };
                    options.only = value()?.split(',').map(case).collect::<Result<_, _>>()?;
                }
                "--json" => options.json = Some(value()?.into()),
                "--history" => options.history = Some(value()?.into()),
                _ => return Err(USAGE.into()),
            }
        }
        match options.times {
            0 => Err(USAGE.into()),
            _ => Ok(options),
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match compare().await {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("{e:?}");
            ExitCode::FAILURE
        }
    }
}

/// Returns whether nothing took longer than it may.
async fn compare() -> Result<bool> {
    let options = Options::read(std::env::args().skip(1))?;
    let mut results = match options.address.split(':').next() {
        Some(Postgres::SCHEME | "postgresql") => measure::<Postgres>(&options).await?,
        Some(MySql::SCHEME | "mariadb") => measure::<MySql>(&options).await?,
        Some(Mongodb::SCHEME) => measure::<Mongodb>(&options).await?,
        _ => {
            return Err("the address has to begin with postgres://, mysql:// or mongodb://".into());
        }
    };
    if let Some(path) = &options.history {
        let history = History::read(path)?;
        for one in &mut results.cases {
            one.usual = history.usual(&results.database, one.case);
        }
        let times = |one: &Measured| (one.case, one.times_as_long.median);
        history.add(path, &results.database, results.cases.iter().map(times))?;
    }
    if let Some(path) = &options.json {
        std::fs::write(path, serde_json::to_string_pretty(&results)?)?;
    }
    results.print();
    let slow = results.too_slow();
    for (one, usual) in &slow {
        let (what, times) = (&one.what, one.times_as_long);
        println!("SLOW: {what}: {times} times as long as by hand, and {usual:.2} is usual");
    }
    Ok(slow.is_empty())
}

async fn measure<D: Db>(options: &Options) -> Result<Results> {
    let db = D::connect(&options.address, "batchwright_bench").await?;
    let database = db.name().await?;
    let sizes = Sizes::USUAL;
    let mut bench = Bench::new(db, sizes).await?;
    let mut cases = vec![];
    for &case in &options.only {
        // The first time of each does not count, because the server and the driver have to learn it.
        for is_job in [false, true] {
            bench.measure(case, is_job).await?;
        }
        let (mut by_hand, mut job) = (vec![], vec![]);
        for turn in 0..options.times {
            // Each of them goes first every other time.
            let first = turn % 2 == 1;
            for is_job in [first, !first] {
                let took = bench.measure(case, is_job).await?.as_secs_f64() * 1000.0;
                if is_job { &mut job } else { &mut by_hand }.push(took);
            }
        }
        let more =
            Spread::of(job.iter().copied()).median - Spread::of(by_hand.iter().copied()).median;
        let measured = Measured {
            case,
            what: sizes.words(case),
            times_as_long: Spread::of(job.iter().zip(&by_hand).map(|(job, by_hand)| job / by_hand)),
            usual: None,
            more_per_chunk: more / sizes.chunks(case) as f64,
            by_hand,
            job,
        };
        eprintln!("{}: {} times as long", case.name(), measured.times_as_long);
        cases.push(measured);
    }
    Ok(Results { database, cases })
}

impl Results {
    /// Those that took much longer than usual, compared with the loop beside them, and what is usual.
    fn too_slow(&self) -> Vec<(&Measured, f64)> {
        let cases = self.cases.iter();
        let known = cases.filter_map(|one| Some((one, one.usual?)));
        known
            .filter(|(one, usual)| one.times_as_long.median > usual * TOO_MUCH)
            .collect()
    }

    /// Two tables in Markdown.
    fn print(&self) {
        let one_thing = |one: &&Measured| one.case.is_about_one_thing();
        let (without, by_hand): (Vec<_>, Vec<_>) = self.cases.iter().partition(one_thing);
        for (cases, first, second) in [
            (by_hand, "By hand, in seconds", "As a job"),
            (without, "Without it, in seconds", "With it"),
        ] {
            if cases.is_empty() {
                continue;
            }
            println!(
                "| {} | {first} | {second} | More for each transaction |",
                self.database
            );
            println!("|---|---|---|---|");
            for one in cases {
                let (what, more) = (&one.what, one.more_per_chunk);
                let [by_hand, job] = [&one.by_hand, &one.job]
                    .map(|times| Spread::of(times.iter().map(|time| time / 1000.0)));
                println!("| {what} | {by_hand} | {job} | {more:.2} ms |");
            }
            println!();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each case works, and the job leaves behind what the loop does. [`Bench::measure`] looks at that.
    async fn both_do_the_same<D: Db>(variable: &str) {
        let Ok(address) = std::env::var(variable) else {
            eprintln!("left out: {variable} is not set");
            return;
        };
        let sizes = Sizes {
            rows: 3500,
            with_bad: 2500,
            calls: 130,
            parts: 20,
        };
        // Others can run the same tests on this server.
        let name = batchwright_testkit::conformance::new_name();
        let db = D::connect(&address, &name);
        let db = db.await.expect("the server is there");
        let mut bench = Bench::new(db.clone(), sizes)
            .await
            .expect("the tables are made");
        for case in Case::ALL {
            for is_job in [false, true] {
                let measured = bench.measure(case, is_job).await;
                measured.unwrap_or_else(|e| panic!("{case:?}, as a job: {is_job}: {e:?}"));
            }
        }
        drop(bench);
        db.remove().await.expect("the database is removed");
    }

    #[tokio::test]
    async fn a_job_and_a_loop_do_the_same_in_postgresql() {
        both_do_the_same::<Postgres>("BATCHWRIGHT_PG").await;
    }

    #[tokio::test]
    async fn a_job_and_a_loop_do_the_same_in_mysql() {
        both_do_the_same::<MySql>("BATCHWRIGHT_MYSQL").await;
    }

    #[tokio::test]
    async fn a_job_and_a_loop_do_the_same_in_mariadb() {
        both_do_the_same::<MySql>("BATCHWRIGHT_MARIADB").await;
    }

    #[tokio::test]
    async fn a_job_and_a_loop_do_the_same_in_mongodb() {
        both_do_the_same::<Mongodb>("BATCHWRIGHT_MONGODB").await;
    }

    /// Only what takes much longer than usual is found, and only if somebody knows what is usual.
    #[test]
    fn what_is_too_slow() {
        let measured = |case, times, usual| Measured {
            case,
            what: String::new(),
            by_hand: vec![],
            job: vec![],
            times_as_long: Spread::of([times]),
            usual,
            more_per_chunk: 0.0,
        };
        let results = Results {
            database: "MySQL 8.4.3".into(),
            cases: vec![
                measured(Case::Load, 1.79, Some(1.2)),
                measured(Case::Copy, 1000.0, None),
                measured(Case::Watch, 1.79, Some(1.0)),
            ],
        };
        let slow = results.too_slow();
        assert_eq!(slow.len(), 1);
        assert_eq!((slow[0].0.case, slow[0].1), (Case::Watch, 1.0));
    }

    #[test]
    fn what_can_be_asked_for() {
        let read = |args: &str| Options::read(args.split_whitespace().map(Into::into));
        let options = read("postgres://a/b --only load,bad --times 3 --history h").unwrap();
        assert_eq!(options.only, [Case::Load, Case::Bad]);
        assert_eq!((options.times, options.history), (3, Some("h".into())));
        assert_eq!(read("postgres://a/b").unwrap().only, Case::ALL);
        for wrong in ["", "a --times", "a --times 0", "a --only loud", "a --quick"] {
            assert!(read(wrong).is_err(), "{wrong}");
        }
    }
}
