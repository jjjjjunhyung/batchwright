//! Compares jobs with loops that do the same and were written by hand: with the same driver, the same statements and as many rows in
//! a transaction. The loops can go on after a crash as well, so they save how far they have come.
//!
//! ```sh
//! batchwright-bench <address> [--times 9] [--only load,copy] [--json <file>] [--check]
//! ```
//!
//! The address is that of any database, such as `postgres://postgres:secret@127.0.0.1:5432/postgres`,
//! `mysql://root@127.0.0.1:3306/mysql` (also for MariaDB) or `mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs`. This
//! makes the schema `bench` there, and in the others the database `batchwright_bench`. The server should wait for the disk at each commit,
//! as servers do unless told otherwise.
//!
//! The job and the loop take turns, so that whatever else the computer does holds up both. This prints a table for the README, with
//! the middle one of the times, and between which two the middle half of them lies. With `--json` all single times go to a file. With
//! `--check` it fails if a job takes longer than `limits.rs` allows, compared with the loop beside it.

mod cases;
mod db;
mod limits;
mod mongo;
mod mysql;
mod numbers;
mod postgres;

use batchwright::Result;
use cases::{Bench, Case, Sizes};
use db::Db;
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
    limit: f64,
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
    checks: bool,
}

const USAGE: &str =
    "batchwright-bench <address> [--times 9] [--only load,copy] [--json <file>] [--check]";

impl Options {
    fn read(args: impl Iterator<Item = String>) -> Result<Self> {
        let mut args = args.peekable();
        let mut options = Options {
            address: args.next().ok_or(USAGE)?,
            times: 9,
            only: Case::ALL.into(),
            json: None,
            checks: false,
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
                "--check" => options.checks = true,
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
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

/// Returns whether nothing took longer than it may.
async fn compare() -> Result<bool> {
    let options = Options::read(std::env::args().skip(1))?;
    let results = match options.address.split(':').next() {
        Some(Postgres::SCHEME | "postgresql") => measure::<Postgres>(&options).await?,
        Some(MySql::SCHEME | "mariadb") => measure::<MySql>(&options).await?,
        Some(Mongodb::SCHEME) => measure::<Mongodb>(&options).await?,
        _ => {
            return Err("the address has to begin with postgres://, mysql:// or mongodb://".into());
        }
    };
    if let Some(path) = &options.json {
        std::fs::write(path, serde_json::to_string_pretty(&results)?)?;
    }
    results.print();
    let slow = results.too_slow();
    for one in &slow {
        let (what, times, limit) = (&one.what, one.times_as_long, one.limit);
        println!("SLOW: {what}: {times} times as long, and the limit is {limit:.2}");
    }
    Ok(slow.is_empty() || !options.checks)
}

async fn measure<D: Db>(options: &Options) -> Result<Results> {
    let db = D::connect(&options.address).await?;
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
            limit: limits::limit(&database, case),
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
    /// Those that took longer than they may, compared with the loop beside them.
    fn too_slow(&self) -> Vec<&Measured> {
        let is_slow = |one: &&Measured| one.times_as_long.median > one.limit;
        self.cases.iter().filter(is_slow).collect()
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
        let db = D::connect(&address).await.expect("the server is there");
        let mut bench = Bench::new(db, sizes).await.expect("the tables are made");
        for case in Case::ALL {
            for is_job in [false, true] {
                let measured = bench.measure(case, is_job).await;
                measured.unwrap_or_else(|e| panic!("{case:?}, as a job: {is_job}: {e}"));
            }
        }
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

    /// Every case has a limit in each database, and what takes longer is found.
    #[test]
    fn what_is_too_slow() {
        let measured = |case, database, times| Measured {
            case,
            what: String::new(),
            by_hand: vec![],
            job: vec![],
            times_as_long: Spread::of([times]),
            limit: limits::limit(database, case),
            more_per_chunk: 0.0,
        };
        for database in [
            "PostgreSQL 17.2",
            "MySQL 8.4.3",
            "MariaDB 11.8.2",
            "MongoDB 6.0.19",
        ] {
            let cases = Case::ALL.map(|case| measured(case, database, 1000.0));
            let results = Results {
                database: database.into(),
                cases: cases.into(),
            };
            assert_eq!(results.too_slow().len(), Case::ALL.len());
        }
        let results = Results {
            database: String::new(),
            cases: vec![
                measured(Case::Load, "PostgreSQL 17.2", 1.79),
                measured(Case::Watch, "PostgreSQL 17.2", 1.79),
            ],
        };
        let slow = results.too_slow();
        assert_eq!(slow.len(), 1);
        assert_eq!(slow[0].case, Case::Watch);
    }

    #[test]
    fn what_can_be_asked_for() {
        let read = |args: &str| Options::read(args.split_whitespace().map(Into::into));
        let options = read("postgres://a/b --only load,bad --times 3 --check").unwrap();
        assert_eq!(options.only, [Case::Load, Case::Bad]);
        assert_eq!((options.times, options.checks), (3, true));
        assert_eq!(read("postgres://a/b").unwrap().only, Case::ALL);
        for wrong in ["", "a --times", "a --times 0", "a --only loud", "a --quick"] {
            assert!(read(wrong).is_err(), "{wrong}");
        }
    }
}
