//! What a process does, and what an operator does from outside. All of this is compiled twice, with each of the two versions
//! of the crate. So it has only what both have: a name that is another one in a later version cannot be here.

mod job;
mod mongo;
mod postgres;

use super::batchwright;
use crate::work::{Call, JOB, KEY, LEASE, Look, Place, Said, Told, Work};
use batchwright::store::{Counts, RunQuery, Store};
use batchwright::{Error, Job, Result};
use job::{Hand, job};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::error::Error as StdError;
use std::process::ExitCode;
use std::time::{Duration, Instant};
use tokio::runtime::Builder;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// A database, and what the job writes there.
trait Db: Clone + Send + Sync + 'static {
    type Tx: Send + 'static;
    type Store: Store<Tx = Self::Tx> + Clone;
    /// What a row usually has as its key there, if it is no number.
    type Key: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync + 'static;

    async fn connect(place: &Place) -> Result<Self>;
    fn store(&self) -> &Self::Store;
    async fn prepare(&self) -> Result<(), Error>;

    /// The number is at the end of the key.
    fn key(id: i64) -> Self::Key;
    /// Writes rows of a step: an id and a number for each.
    async fn write(&self, tx: &mut Self::Tx, step: &str, rows: &[Row]) -> Result<()>;
    /// How many rows these steps have written, and the sum of their numbers.
    async fn total(&self, tx: &mut Self::Tx, steps: &[&str]) -> Result<(i64, i64)>;
}

/// An id and a number.
type Row = (i64, i64);

/// The number that the database refuses.
pub const REFUSED: i64 = -13;

/// Does the work, says how it ended, and ends.
pub fn main(work: Work) -> ExitCode {
    // For a person who wants to know what has happened. Both versions say it under the same name.
    let log = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false);
    let engine = Targets::new().with_target("batchwright", LevelFilter::DEBUG);
    tracing_subscriber::registry().with(log).with(engine).init();
    std::thread::spawn(|| {
        loop {
            let since = Instant::now();
            std::thread::sleep(LEASE / 20);
            if since.elapsed() > LEASE / 2 {
                Said::HeldUp.say();
            }
        }
    });
    let mut runtime = match work.manner.threads {
        true => Builder::new_multi_thread(),
        false => Builder::new_current_thread(),
    };
    let runtime = runtime.enable_all().build().expect("a runtime");
    let told = match work.place.is_mongodb() {
        true => runtime.block_on(start::<mongo::Mongodb>(work)),
        false => runtime.block_on(start::<postgres::Postgres>(work)),
    };
    let told = told.unwrap_or_else(|error| Told::Failed {
        kind: kind(&*error),
        error: chain(&*error),
    });
    let is_completed = matches!(told, Told::Completed { .. });
    Said::Told(told).say();
    match is_completed {
        true => ExitCode::SUCCESS,
        false => ExitCode::FAILURE,
    }
}

async fn start<D: Db>(work: Work) -> Result<Told> {
    let db = D::connect(&work.place).await?;
    if work.prepares {
        db.prepare().await?;
        Said::At("prepared".into()).say();
    }
    let mut start = Job::new(JOB, KEY).params(&work.day).lease(LEASE);
    if work.is_alone {
        start = start.alone();
    }
    let my = Hand::new(db.clone(), work);
    let report = start.run(db.store(), async |cx| job(cx, &my).await).await?;
    Ok(Told::Completed {
        value: serde_json::to_value(report.value)?,
        already: report.already_completed,
    })
}

/// The name of the kind of an error, if the engine has made it.
fn kind(error: &(dyn StdError + 'static)) -> String {
    let own = error.downcast_ref::<Error>();
    own.map_or("none".into(), |own| format!("{:?}", own.kind()))
}

/// An error with all that caused it.
fn chain(error: &(dyn StdError + 'static)) -> String {
    let (mut text, mut cause) = (error.to_string(), error.source());
    while let Some(error) = cause {
        text += &format!(": {error}");
        cause = error.source();
    }
    text
}

/// Somebody who operates the jobs of a place with this version.
pub struct Operator(Kind);

enum Kind {
    Mongodb(mongo::Mongodb),
    Postgres(postgres::Postgres),
}

impl Operator {
    /// Connects to the database, which does not need to have any tables.
    pub async fn connect(place: &Place) -> Result<Self> {
        Ok(Operator(match place.is_mongodb() {
            true => Kind::Mongodb(mongo::Mongodb::connect(place).await?),
            false => Kind::Postgres(postgres::Postgres::connect(place).await?),
        }))
    }

    /// Does this.
    pub async fn call(&self, call: Call) -> Result<()> {
        match &self.0 {
            Kind::Mongodb(db) => does(db, call).await,
            Kind::Postgres(db) => does(db, call).await,
        }
    }

    /// Looks at the run, if it is there.
    pub async fn look(&self) -> Result<Option<Look>> {
        match &self.0 {
            Kind::Mongodb(db) => looks(db).await,
            Kind::Postgres(db) => looks(db).await,
        }
    }
}

async fn does<D: Db>(db: &D, call: Call) -> Result<()> {
    let store = db.store();
    match call {
        Call::Prepare => db.prepare().await?,
        Call::Stop => drop(store.stop(JOB, KEY).await?),
        Call::Unblock => store.unblock(JOB, KEY).await?,
        Call::Abandon => store.abandon(JOB, KEY).await?,
        Call::Again => store.again(JOB, KEY).await?,
        Call::Delete => drop(store.delete(Duration::ZERO).await?),
    }
    Ok(())
}

async fn looks<D: Db>(db: &D) -> Result<Option<Look>> {
    let store = db.store();
    let runs = store.runs(&RunQuery::new().job(JOB)).await?;
    let Some(run) = runs.into_iter().max_by_key(|run| run.round) else {
        return Ok(None);
    };
    let steps = store.steps(run.run).await?.into_iter().map(|step| {
        let counts = counts(step.counts);
        (step.step, step.parts, step.done, counts)
    });
    let steps = steps.collect();
    let rejects = store.rejects(run.run, 0, 1000).await?.into_iter();
    let rejects = rejects.map(|one| (one.step, one.part as i64, one.position, one.kind));
    Ok(Some(Look {
        state: run.state,
        has_begun: run.last_start.is_some(),
        value: run.value,
        steps,
        rejects: rejects.collect(),
    }))
}

fn counts(all: Counts) -> [u64; 4] {
    [all.read, all.written, all.rejected, all.in_doubt]
}
