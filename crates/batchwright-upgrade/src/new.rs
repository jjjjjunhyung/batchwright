//! The program with the version of this repository, and what only this version can see of a run.

use crate::work::{JOB, KEY, Place};
use ::batchwright;
use batchwright::Result;
use batchwright::mongodb::Mongo;
use batchwright::postgres::{Pg, pool_options};
use batchwright::store::{Counts, Store};
use sqlx::postgres::PgConnectOptions;

// Twice, because that is what it is for.
#[allow(clippy::duplicate_mod)]
#[path = "program/mod.rs"]
pub mod program;

/// Somebody who asks for what the published version does not show.
pub enum Eyes {
    /// In MongoDB.
    Mongodb(Mongo),
    /// In PostgreSQL.
    Postgres(Pg),
}

impl Eyes {
    /// Connects to the database, which does not need to have any tables.
    pub async fn connect(place: &Place) -> Result<Self> {
        if place.is_mongodb() {
            let store = Mongo::connect(&place.server, &place.database).await?;
            return Ok(Eyes::Mongodb(store));
        }
        let options: PgConnectOptions = place.server.parse()?;
        let pool = pool_options().max_connections(1);
        let pool = pool.connect_lazy_with(options.database(&place.database));
        Ok(Eyes::Postgres(Pg::new(pool)))
    }

    /// What is wrong with the numbers of the run, whichever version has completed it. They have to go together with the steps and the
    /// items that were set aside, which both versions show.
    pub async fn look(&self) -> Result<Vec<String>> {
        match self {
            Eyes::Mongodb(store) => look(store).await,
            Eyes::Postgres(store) => look(store).await,
        }
    }
}

async fn look(store: &impl Store) -> Result<Vec<String>> {
    let run = store.find(JOB, KEY).await?.ok_or("there is no run")?;
    let (mut counts, mut left_out) = (Counts::default(), 0);
    for step in store.steps(run.run).await? {
        left_out += u64::from(step.failure.is_some());
        if !step.step.contains(" > ") {
            counts.read += step.counts.read;
            counts.written += step.counts.written;
        }
    }
    for item in store.rejects(run.run, 0, 10_000).await? {
        match &*item.kind {
            "doubt" => counts.in_doubt += 1,
            _ => counts.rejected += 1,
        }
    }
    let starts = store.starts(run.run, 10_000).await?.len() as u64;
    let wants = (counts, left_out, starts);
    let has = (run.counts, run.left_out, run.starts);
    let wrong = (has != wants)
        .then(|| format!("the run has {has:?}, and its steps, items and starts come to {wants:?}"));
    Ok(Vec::from_iter(wrong))
}
