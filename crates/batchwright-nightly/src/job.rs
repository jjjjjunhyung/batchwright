//! The job: a file is loaded, its rows are added to those of the other days, and the oldest day goes away.

use crate::db::{Count, Db, Goes, Total};
use batchwright::{Cx, Result, Source, csv, pages};
use std::path::PathBuf;

/// What a start has to do, and how it does it. Every start can do it in another way.
#[derive(Debug, Clone)]
pub struct Work {
    pub day: String,
    pub file: PathBuf,
    /// How many rows a transaction has.
    pub chunk: usize,
    /// How many days stay beside this one.
    pub keep: u32,
}

/// The name of the job. The key of a run is its day.
pub const JOB: &str = "downloads";

pub async fn job<D: Db>(cx: Cx<D::Tx>, db: &D, work: &Work) -> Result<Total> {
    let (day, chunk) = (&*work.day, work.chunk);

    let rows = cx.step("load").read(csv::<Count>(&work.file)).chunks(chunk);
    let load = async |tx: &mut D::Tx, rows: &[Count]| {
        db.insert(tx, day, rows).await?;
        say("load", rows);
        Ok(())
    };
    rows.write(load).await?;

    let rows = cx.step("sum").read(rows_of(db, day)).chunks(chunk);
    let sum = async |tx: &mut D::Tx, rows: &[Count]| {
        db.sum(tx, rows, Goes::In).await?;
        say("sum", rows);
        Ok(())
    };
    rows.write(sum).await?;

    let old = cx
        .step("forget")
        .parts(async || db.too_old(work.keep).await);
    let forget = old.each(2, async |part, old: String| {
        let rows = part.read(rows_of(db, &old)).chunks(chunk);
        let forget = async |tx: &mut D::Tx, rows: &[Count]| {
            db.sum(tx, rows, Goes::Out).await?;
            db.remove(tx, &old, rows).await?;
            say("forget", rows);
            Ok(())
        };
        rows.write(forget).await?;
        Ok(())
    });
    forget.await?;

    let total = cx.step("total").tx(async |tx| db.total(tx, day).await);
    Ok(total.await?)
}

/// The rows of a day that are in the table.
fn rows_of<D: Db>(db: &D, day: &str) -> impl Source<Item = Count, Position = i64> {
    let (db, day) = (db.clone(), day.to_owned());
    let page = move |last: Option<i64>| {
        let (db, day) = (db.clone(), day.clone());
        async move { db.page(&day, last).await }
    };
    pages("version", page, |row: &Count| row.version)
}

/// Tells tools/nightly.py how far this process is. The rows are written, and perhaps not saved yet.
fn say(step: &str, rows: &[Count]) {
    println!("{step} {}", rows.len());
}
