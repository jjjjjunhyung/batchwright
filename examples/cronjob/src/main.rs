//! Settles the orders of each day, every night, as a CronJob of Kubernetes: `k8s/cronjob.yaml`. What is done for a day is in `settle.rs`.
//!
//! ```sh
//! settle                      # all days up to yesterday that are not settled yet
//! settle prepare              # makes the tables, as their owner, before a new version is rolled out
//! settle batch show settle    # how the last run stands, why, and what to do. `settle batch help` has all the others
//! ```
//!
//! The day is the key of the run, so nothing is done twice, however often this is started. And it does not ask for yesterday alone. A night
//! that has failed, or in which nobody has started anything, is made up for by the next one. So whoever has repaired something starts
//! the same program again, and there is no command for a single day.
//!
//! How it ends tells Kubernetes what to do: 0 is good, 75 means start it again later, and 78 that somebody has to look at it first.
//!
//! But nobody hears from a job that was never started. So let something else ask every hour, with the same program:
//!
//! ```sh
//! settle batch check --late settle=26h --idle 1h --unclean --since 1d    # ends with 2 if something is not well
//! ```

mod settle;

use batchwright::operate::operate;
use batchwright::postgres::Pg;
use batchwright::store::Store;
use batchwright::{Error, ErrorKind, Job};
use settle::{Settings, settle};
use std::env::var;
use std::io::IsTerminal;
use std::process::ExitCode;
use std::time::Duration;
use tracing::warn;

const JOB: &str = "settle";

/// The setting of this name, or what is meant if there is none.
fn setting(name: &str, usual: &str) -> String {
    var(name).unwrap_or_else(|_| usual.into())
}

/// The days of the last month up to yesterday, the oldest first. Runs that are older can be deleted, or these days would begin anew. The
/// clock of the database is the same wherever this starts.
async fn days(store: &Pg) -> Result<Vec<String>, sqlx::Error> {
    let sql = "select day::date::text
               from (select (now() at time zone $2)::date as today) as clock,
                   generate_series(greatest($1::date, today - 30), today - 1, interval '1 day') as day
               order by day";
    let days = sqlx::query_scalar(sql).bind(setting("FIRST_DAY", "2027-01-01"));
    days.bind(setting("TIME_ZONE", "UTC"))
        .fetch_all(store.pool())
        .await
}

async fn run(store: &Pg, day: &str) -> Result<(), Error> {
    let settings = Settings {
        folder: setting("ORDERS", "."),
        service: setting("SERVICE", "http://127.0.0.1:8080/invoices"),
    };
    let job = Job::new(JOB, day)
        // Kubernetes sends SIGTERM, and kills after 30 seconds unless `terminationGracePeriodSeconds` says something else.
        .stop_on_signals()
        .stop_within(Duration::from_secs(25));
    let report = job.run(store, async |cx| settle(cx, store, day, &settings).await);
    if !report.await?.is_clean() {
        warn!(
            day,
            "it is settled without some orders: `settle batch rejects settle {day}`"
        );
    }
    Ok(())
}

/// Settles what is not settled yet. A bad day does not keep the others waiting, and its error is returned at the end.
async fn run_all(store: &Pg, days: &[String]) -> Result<(), Error> {
    let mut first = None;
    for day in days {
        let before = store.find(JOB, day).await?;
        // One that somebody has given up stays as it is.
        if before.is_some_and(|run| run.state != "open") {
            continue;
        }
        match run(store, day).await {
            // It was told to stop, or the database is away. That is not about this day.
            Err(error) if error.exit_code() == 75 => return Err(error),
            Err(error) => drop(first.get_or_insert(error)),
            Ok(()) => {}
        }
    }
    first.map_or(Ok(()), Err)
}

async fn start(args: &[&str]) -> Result<ExitCode, Error> {
    if !matches!(args, [] | ["prepare"] | ["batch", ..]) {
        let usage = "usage: settle [prepare | batch <command>]";
        return Err(Error::new(ErrorKind::Misuse, usage));
    }
    let address = setting("DATABASE_URL", "postgres://postgres:batch@127.0.0.1/settle");
    let store = Pg::connect(&address).await?;
    let refused =
        |e| Error::new(ErrorKind::Database, "the database has refused something").because(e);
    match args {
        ["batch", command @ ..] => return Ok(operate(&store, command.iter().copied()).await),
        ["prepare"] => {
            store.prepare().await?;
            let tables = sqlx::raw_sql(include_str!("../tables.sql"));
            tables.execute(store.pool()).await.map_err(refused)?;
        }
        _ => run_all(&store, &days(&store).await.map_err(refused)?).await?,
    }
    Ok(ExitCode::SUCCESS)
}

#[tokio::main]
async fn main() -> ExitCode {
    // In a pod nobody looks at the log but a program, and that wants the fields one by one.
    let log = tracing_subscriber::fmt();
    match std::io::stdout().is_terminal() {
        true => log.init(),
        false => log.json().init(),
    }
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match start(&args).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
