//! Loads the downloads of a day from crates.io into a database. `tools/nightly.py` starts it, kills it and looks at what is left.
//!
//! ```sh
//! batchwright-nightly prepare <address>
//! batchwright-nightly load <address> <day> <file> <rows in a transaction> <days that stay>
//! batchwright-nightly unblock <address> <day>
//! batchwright-nightly delete <address> <days since the end of a run>
//! ```
//!
//! The address names a database that is only for this, such as `postgres://postgres:secret@127.0.0.1:5432/nightly`,
//! `mysql://root@127.0.0.1:3306/nightly` (or `mariadb://`) or `mongodb://127.0.0.1:27017/nightly?directConnection=true&replicaSet=rs`.
//!
//! `load` says with a line what it does, `load 500` for 500 rows that it has written, and how it has ended, as JSON.

mod db;
mod job;
mod mongo;
#[cfg(feature = "mysql")]
mod mysql;
mod postgres;

use batchwright::store::Store;
use batchwright::{BoxError, Error, Job, Result};
use db::Db;
use job::{JOB, Work, job};
use serde_json::{Value, json};
use std::process::ExitCode;
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::filter::LevelFilter;

/// How long a process counts as alive. It is the shortest time there is, because whoever comes after a dead one waits for it.
const LEASE: Duration = Duration::from_secs(1);

const USAGE: &str = "batchwright-nightly prepare|load|unblock|delete <address> ..";

#[tokio::main]
async fn main() -> ExitCode {
    let log = tracing_subscriber::fmt().with_writer(std::io::stderr);
    log.with_ansi(false)
        .with_max_level(LevelFilter::INFO)
        .init();
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let done = match args.get(1) {
        Some(address) if address.starts_with("mongodb") => start::<mongo::Mongodb>(&args).await,
        #[cfg(feature = "mysql")]
        Some(address) if address.starts_with("mysql") || address.starts_with("mariadb") => {
            start::<mysql::MySql>(&args).await
        }
        _ => start::<postgres::Postgres>(&args).await,
    };
    let (how, code) = match done {
        Ok(how) => (how, ExitCode::SUCCESS),
        Err(error) => (failed(&error), ExitCode::FAILURE),
    };
    println!("{how}");
    code
}

async fn start<D: Db>(args: &[&str]) -> Result<Value> {
    match *args {
        ["prepare", address] => D::connect(address).await?.prepare().await?,
        ["load", address, day, file, chunk, keep] => {
            let work = Work {
                day: day.into(),
                file: file.into(),
                chunk: chunk.parse()?,
                keep: keep.parse()?,
            };
            return load(&D::connect(address).await?, &work).await;
        }
        ["unblock", address, day] => {
            let db = D::connect(address).await?;
            db.store().unblock(JOB, day).await?;
        }
        ["delete", address, days] => {
            let ended = Duration::from_secs(days.parse::<u64>()? * 24 * 60 * 60);
            let runs = D::connect(address).await?.store().delete(ended).await?;
            return Ok(json!({ "deleted": runs }));
        }
        _ => return Err(USAGE.into()),
    }
    Ok(json!({}))
}

async fn load<D: Db>(db: &D, work: &Work) -> Result<Value> {
    let mut asked = signal(SignalKind::terminate())?;
    let start = Job::new(JOB, &work.day).lease(LEASE);
    let start = start.stop_on(async move {
        asked.recv().await;
    });
    let report = start
        .run(db.store(), async |cx| job(cx, db, work).await)
        .await?;
    Ok(json!({ "total": report.value, "already": report.already_completed }))
}

/// What kind of error it is, if the engine has made it, and all that caused it.
fn failed(error: &BoxError) -> Value {
    let kind = error
        .downcast_ref::<Error>()
        .map(|error| format!("{:?}", error.kind()));
    let (mut text, mut cause) = (error.to_string(), error.source());
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    json!({ "failed": kind, "error": text })
}
