//! Settles the orders of each day, every night, as a CronJob of Kubernetes: `k8s/cronjob.yaml`. What is done for a day is in `settle.rs`.
//!
//! ```sh
//! settle               # all days up to yesterday that are not done yet
//! settle 2027-01-01    # this one
//! settle prepare       # makes the tables, as their owner, before a new version is rolled out
//! ```
//!
//! The day is the key of the run, so nothing is done twice however often this is started. And it does not ask for yesterday alone: a night
//! that has failed, or in which nobody has started anything, is made up for by the next one. So nobody has to start anything by hand.
//!
//! How it ends tells Kubernetes what to do: 0 is good, 75 means start it again later, and 78 that somebody has to look at it first.

mod settle;

use batchwright::postgres::Pg;
use batchwright::{Error, ErrorKind, Job};
use settle::{Settings, settle};
use std::env::var;
use std::process::ExitCode;
use std::time::Duration;

const JOB: &str = "settle";

/// The setting of this name, or what is meant if there is none.
fn setting(name: &str, usual: &str) -> String {
    var(name).unwrap_or_else(|_| usual.into())
}

/// The days that are not done yet, the oldest first. The database knows them all, and its clock is the same wherever this starts. One that
/// somebody has given up is not among them.
async fn open_days(store: &Pg) -> Result<Vec<String>, sqlx::Error> {
    let sql = "select day::date::text
               from generate_series($1::date, (now() at time zone $2)::date - 1, interval '1 day') as day
               left join lateral (
                   select state from batchwright_run where job = $3 and key = day::date::text order by round desc limit 1
               ) run on true
               where state is null or state = 'open'
               order by day";
    let first = sqlx::query_scalar(sql).bind(setting("FIRST_DAY", "2027-01-01"));
    first
        .bind(setting("TIME_ZONE", "UTC"))
        .bind(JOB)
        .fetch_all(store.pool())
        .await
}

async fn run(store: &Pg, day: &str) -> Result<(), Error> {
    let settings = Settings {
        folder: setting("ORDERS", "."),
        service: setting("SERVICE", "http://127.0.0.1:8080/invoices"),
    };
    let report = Job::new(JOB, day)
        // Kubernetes sends SIGTERM, and kills after 30 seconds unless `terminationGracePeriodSeconds` says something else.
        .stop_on_signals()
        .stop_within(Duration::from_secs(25))
        .run(store, async |cx| settle(cx, store, day, &settings).await)
        .await?;
    for step in report.steps {
        println!("{day} {step:?}");
    }
    Ok(())
}

async fn start(args: &[&str]) -> Result<(), Error> {
    let store = Pg::connect(&setting(
        "DATABASE_URL",
        "postgres://postgres:batch@127.0.0.1/postgres",
    ))
    .await?;
    let failed =
        |e| Error::new(ErrorKind::Database, "the database has refused something").because(e);
    match args {
        [] => {
            for day in open_days(&store).await.map_err(failed)? {
                run(&store, &day).await?;
            }
        }
        ["prepare"] => {
            store.prepare().await?;
            sqlx::raw_sql(include_str!("../tables.sql"))
                .execute(store.pool())
                .await
                .map_err(failed)?;
        }
        [day] => run(&store, day).await?,
        _ => {
            return Err(Error::new(
                ErrorKind::Misuse,
                "usage: settle [<day> | prepare]",
            ));
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match start(&args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
