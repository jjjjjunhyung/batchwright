//! Settles the orders of each day, every night, as a CronJob of Kubernetes: `k8s/cronjob.yaml`. What is done for a day is in `settle.rs`.
//!
//! ```sh
//! settle            # all days up to yesterday that are not settled yet
//! settle prepare    # makes the tables, as their owner, before a new version is rolled out
//! ```
//!
//! The day is the key of the run, so nothing is done twice, however often this is started. And it does not ask for yesterday alone. A night
//! that has failed, or in which nobody has started anything, is made up for by the next one. So whoever has repaired something starts
//! the same program again, and there is no command for a single day.
//!
//! How it ends tells Kubernetes what to do: 0 is good, 75 means start it again later, and 78 that somebody has to look at it first.

mod settle;

use batchwright::postgres::Pg;
use batchwright::store::Store;
use batchwright::{Error, ErrorKind, Job};
use settle::{Settings, settle};
use std::env::var;
use std::io::IsTerminal;
use std::process::ExitCode;
use std::time::Duration;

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
    let ended = job.run(store, async |cx| settle(cx, store, day, &settings).await);
    ended.await.map(drop)
}

async fn start(args: &[&str]) -> Result<ExitCode, Error> {
    if !matches!(args, [] | ["prepare"]) {
        return Err(Error::new(ErrorKind::Misuse, "usage: settle [prepare]"));
    }
    let address = setting("DATABASE_URL", "postgres://postgres:batch@127.0.0.1/settle");
    let store = Pg::connect(&address).await?;
    let refused =
        |e| Error::new(ErrorKind::Database, "the database has refused something").because(e);
    match args {
        // The commands for whoever looks after the runs have their place here: `settle batch ..`.
        ["prepare"] => {
            store.prepare().await?;
            let tables = sqlx::raw_sql(include_str!("../tables.sql"));
            tables.execute(store.pool()).await.map_err(refused)?;
        }
        _ => {
            for day in days(&store).await.map_err(refused)? {
                // One that somebody has given up stays as it is.
                let before = store.find(JOB, &day).await?;
                if before.is_none_or(|run| run.state == "open") {
                    run(&store, &day).await?;
                }
            }
        }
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
