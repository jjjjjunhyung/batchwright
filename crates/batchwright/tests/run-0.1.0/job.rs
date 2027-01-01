//! A job of which version 0.1.0 has done one half. Then its process was killed. What the database had at that moment is in
//! `postgres.sql` and `mongodb.json`, and every later version has to do the other half (R6).
//!
//! `batchwright-upgrade record` writes these files. For that it compiles this one with 0.1.0, and the tests compile it with the
//! version of the repository. So it has only what both have.

#[path = "files.rs"]
pub mod files;

use super::batchwright::store::Counts;
use super::batchwright::{Csv, Cx, Doubt, Part, Result, Source, csv, not_sent, pages, passing};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// The name of the job, and the key of the run.
pub const RUN: (&str, &str) = ("import", "2027-01-01");

/// The parameters of the run.
#[derive(Debug, Serialize, Deserialize)]
pub struct Params {
    year: i32,
    shop: String,
}

pub fn params() -> Params {
    Params {
        year: 2027,
        shop: "the \"new\" one's café".into(),
    }
}

/// What is around the job.
pub trait Around {
    type Tx: Send + 'static;

    /// Writes a row with this number.
    async fn put(&self, tx: &mut Self::Tx, row: i64) -> Result<()>;

    /// These items of a step go out. If it is `again`, they may have been sent before.
    fn send(&self, step: &str, ids: Vec<i64>, again: bool);

    /// The process of 0.1.0 was killed when it had come to all of these points. It does not go on after them, and any other one
    /// does.
    async fn stop_here(&self, point: &str);

    /// Where the [`files`] are.
    fn folder(&self) -> PathBuf;
}

/// What the job returns.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Outcome {
    pub day: Day,
    pub load: Counts,
    pub shapes: Counts,
    pub files: Counts,
}

/// What the first step returns.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct Day {
    pub date: String,
    pub number: u32,
}

/// What a part of `files` has to do.
#[derive(Debug, Clone, Serialize, Deserialize)]
enum File {
    /// Writes the numbers of the orders, each with this one added. The file is known by its content.
    Orders(i64),
    /// The same, and it is known by its time.
    OrdersByTime(i64),
    /// Writes one row, in one transaction.
    Row { id: i64 },
    /// One step returns the last number, and another one writes all up to there.
    Rows { first: i64, last: i64 },
    /// Chunks that go out once at most.
    Mails,
    /// Items that can go out again. Each has a result of its own.
    Calls,
    /// Items that go out once at most.
    Pushes,
}

pub async fn job<A: Around>(cx: Cx<A::Tx>, around: &A) -> Result<Outcome> {
    let day = cx.step("day").run(async |_again| {
        let date = "2027-01-01".into();
        Ok(Day { date, number: 5 })
    });
    let day = day.await?;
    let orders = cx.step("load").read(orders(around)).chunks(4);
    let load = orders
        .max_rejects(2)
        .map(number)
        .write(async |tx, ids| put(around, tx, ids).await);
    let load = load.await?;
    let load: Counts = cx.step("loaded").run(async |_again| Ok(load)).await?;
    let shapes = csv(around.folder().join("shapes.csv"));
    let shapes = shapes.delimiter(b';').comment(b'#').skip_lines(2);
    let shapes = set_aside(&cx, "shapes", shapes).await?;
    let windows = csv(around.folder().join("windows.csv")).header(false);
    set_aside(&cx, "windows", windows).await?;

    // The receiver does not take them, so the job goes on without the step.
    let offers = cx.step("offers").read(items("id", 1..=9, |id| id));
    let send = async |offers: &[Item<i64>], again: bool| {
        around.send("offers", ids(offers), again);
        match offers[0].id {
            1 => Ok(()),
            _ => Err("nobody wants them".into()),
        }
    };
    if let Err(error) = offers.chunks(4).send(Doubt::Resend, send).await {
        cx.go_on_without(error).await?;
    }

    // The part with one row is done soon. Then the process works on all others but the last one.
    let split = async || {
        Ok(vec![
            File::Orders(1000),
            File::OrdersByTime(2000),
            File::Row { id: 2900 },
            File::Rows {
                first: 3001,
                last: 3007,
            },
            File::Mails,
            File::Calls,
            File::Pushes,
            File::Rows {
                first: 4001,
                last: 4003,
            },
        ])
    };
    let files = cx.step("files").parts(split);
    let files = files.each(6, async |part, file| work_on(&part, file, around).await);
    let files = files.await?;
    let last = async |tx: &mut A::Tx| put(around, tx, &[9000]).await;
    cx.step("last").tx(last).await?;
    Ok(Outcome {
        day,
        load,
        shapes,
        files,
    })
}

async fn work_on<A: Around>(part: &Part<A::Tx>, file: File, around: &A) -> Result<()> {
    match file {
        File::Orders(add) => read(part, orders(around), add, around).await?,
        File::OrdersByTime(add) => read(part, orders(around).by_time(), add, around).await?,
        File::Row { id } => {
            part.tx(async |tx| put(around, tx, &[id]).await).await?;
        }
        File::Rows { first, last } => {
            let last: i64 = part.step("last").run(async |_again| Ok(last)).await?;
            let rows = part.step("rows").read(items("id", first..=last, |id| id));
            let rows = rows.chunks(3).map(async |row: Item<i64>| Ok(row.id));
            rows.write(async |tx, ids| put(around, tx, ids).await)
                .await?;
        }
        File::Mails => {
            let mails = items("day, id", 1..=8, |id| ("2027-01-01".to_string(), id));
            let send = async |mails: &[Item<_>], again: bool| {
                around.send("mails", ids(mails), again);
                if mails[0].id == 4 {
                    around.stop_here("mails").await;
                }
                Ok(())
            };
            part.read(mails).chunks(3).send(Doubt::Record, send).await?;
        }
        File::Calls => {
            let calls = items("name", 1..=8, |id| format!("call {id}"));
            let calls = part.read(calls).chunks(5).max_rejects(1);
            let was_busy = AtomicBool::new(false);
            let send = async |calls: &[Item<String>], again: bool| {
                if ids(calls) == [3] {
                    around.stop_here("calls").await;
                }
                let result = |call: &Item<String>| match call.id {
                    2 => Err(not_sent("there is no such number")),
                    3 if !was_busy.swap(true, Relaxed) => Err(passing(not_sent("it is busy"))),
                    _ => Ok(()),
                };
                let results: Vec<_> = calls.iter().map(result).collect();
                let sent = ids(calls).into_iter().zip(&results);
                let sent = sent.filter_map(|(id, result)| result.is_ok().then_some(id));
                around.send("calls", sent.collect(), again);
                Ok(results)
            };
            calls.send_each(Doubt::Resend, send).await?;
        }
        File::Pushes => {
            let pushes = items("_id", 1..=8, |id| Oid {
                oid: format!("6a0fb3cf{id:016}"),
            });
            let send = async |pushes: &[Item<Oid>], again: bool| {
                around.send("pushes", ids(pushes), again);
                if pushes[0].id == 4 {
                    around.stop_here("pushes").await;
                }
                Ok(pushes.iter().map(|_| Ok(())).collect())
            };
            let pushes = part.read(pushes).chunks(3);
            pushes.send_each(Doubt::Record, send).await?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
struct Order {
    id: i64,
    amount: i64,
}

fn orders<A: Around>(around: &A) -> Csv<Order> {
    csv(around.folder().join("orders.csv"))
}

async fn number(order: Order) -> Result<i64> {
    match order.amount {
        ..0 => Err(format!("order {} costs less than nothing", order.id).into()),
        _ => Ok(order.id),
    }
}

/// A step that wants no row of a file. So the tables have the position of each of them.
async fn set_aside<Tx: Send + 'static>(
    cx: &Cx<Tx>,
    step: &str,
    rows: Csv<(i64, String)>,
) -> Result<Counts> {
    let rows = cx.step(step).read(rows).chunks(4).max_rejects(9);
    let rows = rows.map(async |_| Err::<(), _>("nobody wants it".into()));
    Ok(rows.write(async |_, _| Ok(())).await?)
}

/// A part that reads orders.
async fn read<A: Around>(
    part: &Part<A::Tx>,
    orders: Csv<Order>,
    add: i64,
    around: &A,
) -> Result<()> {
    let orders = part.read(orders).chunks(4).max_rejects(2);
    let ids = orders.map(async |order| Ok(add + number(order).await?));
    ids.write(async |tx, ids| put(around, tx, ids).await)
        .await?;
    Ok(())
}

async fn put<A: Around>(around: &A, tx: &mut A::Tx, ids: &[i64]) -> Result<()> {
    for id in ids {
        around.put(tx, *id).await?;
        // In the middle of a chunk. What it has written is gone.
        if [1006, 2006, 3004].contains(id) {
            around.stop_here(&id.to_string()).await;
        }
    }
    Ok(())
}

/// Something with a number and a key.
#[derive(Debug, Clone)]
struct Item<K> {
    id: i64,
    key: K,
}

/// What the `ObjectId` of MongoDB looks like as JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Oid {
    #[serde(rename = "$oid")]
    oid: String,
}

fn ids<K>(items: &[Item<K>]) -> Vec<i64> {
    items.iter().map(|item| item.id).collect()
}

/// Items with these numbers, all on one page.
fn items<K>(
    name: &'static str,
    ids: RangeInclusive<i64>,
    key: fn(i64) -> K,
) -> impl Source<Item = Item<K>, Position = K>
where
    K: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync + 'static,
{
    let all: Vec<_> = ids.map(|id| Item { id, key: key(id) }).collect();
    let fetch = move |after: Option<K>| {
        let is_last = |item: &Item<K>| Some(&item.key) == after.as_ref();
        let first = all.iter().position(is_last).map_or(0, |at| at + 1);
        let page = all[first..].to_vec();
        async move { Ok(page) }
    };
    pages(name, fetch, |item: &Item<K>| item.key.clone())
}
