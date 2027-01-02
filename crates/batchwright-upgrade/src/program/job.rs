//! The job. It has every kind of step, and all that can become of an item. What it leaves behind is the same each time, whoever
//! works on it and however often that one is killed. Only what was sent can be in doubt.

use super::batchwright::store::Counts;
use super::batchwright::{Cx, Doubt, Part, Result, Source, csv, not_sent, pages, passing};
use super::{Db, REFUSED, Row};
use crate::work::{Said, Work};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::ops::RangeInclusive;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::sleep;

/// What a job works with besides its `Cx`.
pub struct Hand<D> {
    db: D,
    work: Work,
    /// What has gone wrong here once, and goes well the next time.
    failed: Mutex<BTreeSet<(&'static str, i64)>>,
}

/// What the job returns.
#[derive(Serialize, Deserialize)]
pub struct Outcome {
    day: Day,
    load: Counts,
    total: Total,
}

#[derive(Serialize, Deserialize)]
struct Day {
    date: String,
    number: u32,
}

#[derive(Serialize, Deserialize)]
struct Total {
    rows: i64,
    sum: i64,
}

pub async fn job<D: Db>(cx: Cx<D::Tx>, my: &Hand<D>) -> Result<Outcome> {
    let day = cx.step("day").run(async |again| {
        my.ran("day", again).await;
        let date = my.work.day.clone();
        Ok(Day { date, number: 5 })
    });
    let day = day.await?;
    let load = load(&cx, my).await?;
    prices(&cx, my).await?;
    files(&cx, my).await?;
    sums(&cx, my).await?;
    tokio::try_join!(mails(&cx, my), calls(&cx, my))?;
    tokio::try_join!(posts(&cx, my), pushes(&cx, my))?;
    offers(&cx, my).await?;
    let total = cx.step("total").tx(async |tx| {
        my.at("total").await;
        let (rows, sum) = my.db.total(tx, &["load", "files", "sums"]).await?;
        Ok(Total { rows, sum })
    });
    let total = total.await?;
    Ok(Outcome { day, load, total })
}

#[derive(Debug, Clone, Deserialize)]
struct Order {
    id: i64,
    note: String,
    amount: i64,
}

/// A file with quotes and with bad rows. Some of its items are bad because of what the function makes of them, and some because
/// the database refuses them. The step had another name once.
async fn load<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<Counts> {
    let step = match my.work.is_renamed {
        true => cx.step("import").formerly("load"),
        false => cx.step("load"),
    };
    let orders = step.read(csv::<Order>(my.file("orders.csv")));
    let orders = orders
        .chunks(my.work.manner.chunk)
        .at_once(my.work.manner.at_once)
        .max_rejects(9)
        .filter_map(async |order: Order| match order.amount {
            0 => Ok(None),
            -1 => Err(format!("order {} costs less than nothing", order.id).into()),
            REFUSED => Ok(Some((order.id, REFUSED))),
            _ if order.id == 24 && my.fails_once("load", 24) => Err(passing("nobody answers")),
            amount => Ok(Some((order.id, amount + order.note.len() as i64))),
        });
    let write = async |tx: &mut D::Tx, rows: &[Row]| my.write(tx, "load", rows).await;
    Ok(orders.write(write).await?)
}

#[derive(Debug, Clone, Deserialize)]
struct Price {
    id: i64,
    cents: i64,
}

/// A file with other settings, which is known by its time. One of its rows cannot be read, and the job goes on without the step.
async fn prices<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let prices = csv::<Price>(my.file("prices.csv"))
        .delimiter(b';')
        .comment(b'#')
        .skip_lines(2)
        .trim()
        .by_time();
    let prices = cx.step("prices").read(prices);
    let prices = prices
        .chunks(my.work.manner.chunk)
        .map(async |price: Price| Ok((price.id, price.cents)));
    let write = async |tx: &mut D::Tx, rows: &[Row]| my.write(tx, "prices", rows).await;
    let Err(error) = prices.write(write).await else {
        return Err("the bad price was read".into());
    };
    cx.go_on_without(error).await?;
    let without = cx.step("without prices");
    let note = async |tx: &mut D::Tx| my.write(tx, "without prices", &[(1, 1)]).await;
    Ok(without.tx(note).await?)
}

/// The input of a part.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct File {
    name: String,
    way: Way,
    ids: (i64, i64),
}

/// What is done with a part.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
enum Way {
    Read,
    Steps,
    Tx,
    Run,
    Send,
}

/// Parts with one piece of work of each kind, and parts with steps inside.
async fn files<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let split = async || {
        my.at("split files").await;
        let file = |name: &str, way, ids| File {
            name: name.into(),
            way,
            ids,
        };
        Ok(vec![
            file("more.csv", Way::Read, (0, 0)),
            file("steps", Way::Steps, (101, 117)),
            file("tx", Way::Tx, (201, 204)),
            file("run", Way::Run, (0, 0)),
            file("send", Way::Send, (401, 411)),
            file("more steps", Way::Steps, (501, 506)),
        ])
    };
    let files = cx.step("files").parts(split);
    let work = async |part: Part<D::Tx>, file: File| {
        let (first, last) = file.ids;
        match file.way {
            Way::Read => read_file(&part, my, &file.name).await?,
            Way::Steps => steps(&part, my, first, last).await?,
            Way::Tx => {
                let rows: Vec<_> = (first..=last).map(|id| (id, id)).collect();
                let rows = async |tx: &mut D::Tx| my.write(tx, "files", &rows).await;
                part.tx(rows).await?;
            }
            Way::Run => {
                let run = async |again| {
                    my.ran("file", again).await;
                    Ok(file.name.clone())
                };
                part.run(run).await?;
            }
            Way::Send => {
                let mail = part.step("mail").read(items("id", first..=last, |id| id));
                let mail = mail.chunks(my.work.manner.chunk);
                let send = async |mail: &[Item<i64>], again: bool| {
                    my.send("mail", mail, again).await;
                    Ok(mail.iter().map(|_| Ok(())).collect())
                };
                mail.send_each(Doubt::Record, send).await?;
            }
        }
        Ok(())
    };
    files.each(my.work.manner.parts, work).await?;
    Ok(())
}

/// A file from Windows. The function that writes finds the bad items itself, and gets the line of each.
async fn read_file<D: Db>(part: &Part<D::Tx>, my: &Hand<D>, name: &str) -> Result<()> {
    let orders = part.read(csv::<Order>(my.file(name))).with_position();
    let orders = orders
        .chunks(my.work.manner.chunk)
        .max_rejects(4)
        .map(async |(order, position)| Ok((order, position.line() as i64)));
    let write = async |tx: &mut D::Tx, orders: &[(Order, i64)]| {
        let is_good = |order: &Order| order.amount != REFUSED;
        let good = orders.iter().filter(|(order, _)| is_good(order));
        let rows: Vec<_> = good
            .map(|(order, line)| (order.id, line * 1000 + order.amount))
            .collect();
        my.write(tx, "files", &rows).await?;
        let results = orders.iter().map(|(order, _)| match is_good(order) {
            true => Ok(()),
            false => Err(format!("order {} is refused", order.id).into()),
        });
        Ok(results.collect())
    };
    orders.write_each(write).await?;
    Ok(())
}

/// A part with steps of its own. What one of them returns is the input of the next.
async fn steps<D: Db>(part: &Part<D::Tx>, my: &Hand<D>, first: i64, last: i64) -> Result<()> {
    let end = part.step("end").run(async |again| {
        my.ran(&format!("end {first}"), again).await;
        Ok(last)
    });
    let end: i64 = end.await?;
    let rows = part.step("rows").read(items("id", first..=end, |id| id));
    let rows = rows
        .chunks(my.work.manner.chunk)
        .at_once(my.work.manner.at_once)
        .max_rejects(4)
        .map(async |item: Item<i64>| match item.id % 6 {
            5 => Err(format!("item {} is a bad one", item.id).into()),
            _ => Ok((item.id, 1)),
        });
    let write = async |tx: &mut D::Tx, rows: &[Row]| my.write(tx, "files", rows).await;
    let written = rows.write(write).await?.written as i64;
    let note = async |tx: &mut D::Tx| {
        let row = (first + 90, written);
        my.write(tx, "files", &[row]).await
    };
    Ok(part.step("note").tx(note).await?)
}

/// Parts that have one limit for the bad items of all of them.
async fn sums<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let split = async || {
        my.at("split sums").await;
        Ok(vec![(1, 8), (9, 20), (21, 23)])
    };
    let sums = cx.step("sums").parts(split).max_rejects(3);
    let work = async |part: Part<D::Tx>, (first, last): (i64, i64)| {
        let items = part.read(items("id", first..=last, |id| id));
        let items = items.chunks(my.work.manner.chunk).max_rejects(3);
        let rows = items.map(async |item: Item<i64>| match item.id % 7 {
            4 => Err("it is the fourth one".into()),
            _ => Ok((item.id, item.id)),
        });
        let write = async |tx: &mut D::Tx, rows: &[Row]| my.write(tx, "sums", rows).await;
        rows.write(write).await?;
        Ok(())
    };
    sums.each(my.work.manner.parts, work).await?;
    Ok(())
}

/// Whole chunks go out at most once, and the job keeps a record of what was sent. The key has two fields.
async fn mails<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let mails = items("day, id", 1..=17, |id| ("2027-01-01".to_string(), id));
    let mails = cx.step("mails").read(mails);
    let mails = mails.chunks(my.work.manner.chunk);
    let send = async |mails: &[Item<_>], again: bool| {
        my.send("mails", mails, again).await;
        Ok(1)
    };
    let then = async |tx: &mut D::Tx, mails: &[Item<_>], sent: Option<&i64>| {
        let rows = mails.iter().map(|mail| (mail.id, *sent.unwrap_or(&0)));
        let rows: Vec<_> = rows.collect();
        my.write(tx, "mails", &rows).await
    };
    mails.send_then(Doubt::Record, send, then).await?;
    Ok(())
}

/// Each item has a result of its own, and can go out again. The key is a number.
async fn calls<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let calls = cx.step("calls").read(items("id", 1..=17, |id| id));
    let calls = calls.chunks(my.work.manner.chunk).max_rejects(2).tries(2);
    let send = async |calls: &[Item<i64>], again: bool| {
        let mut results = vec![];
        let mut sent = vec![];
        for call in calls {
            results.push(match call.id {
                3 if my.fails_once("calls", 3) => Err(passing(not_sent("the line is busy"))),
                9 => Err(not_sent("there is no such number")),
                12 => Err(passing(not_sent("nobody is there"))),
                6 if my.fails_once("calls", 6) => {
                    sent.push(call.clone());
                    Err(passing("there was no answer"))
                }
                _ => {
                    sent.push(call.clone());
                    Ok(1)
                }
            });
        }
        my.send("calls", &sent, again).await;
        Ok(results)
    };
    let then = async |tx: &mut D::Tx, calls: &[(Item<i64>, Option<i64>)]| {
        let rows = calls
            .iter()
            .map(|(call, sent)| (call.id, sent.unwrap_or(0)));
        let rows: Vec<_> = rows.collect();
        my.write(tx, "calls", &rows).await
    };
    calls.send_each_then(Doubt::Resend, send, then).await?;
    Ok(())
}

/// Whole chunks that can go out again. The key is a text.
async fn posts<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let posts = items("name", 1..=17, |id| format!("post {id}"));
    let posts = cx.step("posts").read(posts);
    let posts = posts.chunks(my.work.manner.chunk);
    let send = async |posts: &[Item<String>], again: bool| {
        if posts[0].id > 8 && my.fails_once("posts", 8) {
            my.at("posts refused").await;
            return Err(passing(not_sent("the service is busy")));
        }
        my.send("posts", posts, again).await;
        Ok(())
    };
    posts.send(Doubt::Resend, send).await?;
    Ok(())
}

/// Each item has a result of its own, and goes out at most once. The key is the one that rows usually have in this database.
async fn pushes<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let pushes = cx.step("pushes").read(items("_id", 1..=17, D::key));
    let pushes = pushes.chunks(my.work.manner.chunk).max_rejects(1);
    let send = async |pushes: &[Item<D::Key>], again: bool| {
        let result = |push: &Item<D::Key>| match push.id {
            4 => Err(not_sent("this one is gone")),
            7 if my.fails_once("pushes", 7) => Err(passing(not_sent("the service is busy"))),
            _ => Ok(()),
        };
        let results: Vec<_> = pushes.iter().map(result).collect();
        let sent = pushes.iter().zip(&results);
        let sent = sent.filter_map(|(push, result)| result.is_ok().then_some(push.clone()));
        my.send("pushes", &sent.collect::<Vec<_>>(), again).await;
        Ok(results)
    };
    pushes.send_each(Doubt::Record, send).await?;
    Ok(())
}

/// The receiver does not take one of the items, so the job goes on without the step. The items of that chunk are in doubt. In each
/// process it is the same chunk.
async fn offers<D: Db>(cx: &Cx<D::Tx>, my: &Hand<D>) -> Result<()> {
    let offers = cx.step("offers").read(items("id", 1..=10, |id| id));
    let send = async |offers: &[Item<i64>], again: bool| {
        my.send("offers", offers, again).await;
        match offers.iter().any(|offer| offer.id == 7) {
            true => Err("the receiver does not know offer 7".into()),
            false => Ok(()),
        }
    };
    let Err(error) = offers.chunks(4).send(Doubt::Resend, send).await else {
        return Err("the bad offer was sent".into());
    };
    Ok(cx.go_on_without(error).await?)
}

/// Something with a number and a key.
#[derive(Debug, Clone)]
struct Item<K> {
    id: i64,
    key: K,
}

/// Items with these numbers, a few on each page.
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
        let page: Vec<_> = all[first..].iter().take(6).cloned().collect();
        async move { Ok(page) }
    };
    pages(name, fetch, |item: &Item<K>| item.key.clone())
}

impl<D: Db> Hand<D> {
    pub fn new(db: D, work: Work) -> Self {
        Hand {
            db,
            work,
            failed: Mutex::default(),
        }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.work.folder.join(name)
    }

    /// Whether this goes wrong now. In each process that is so the first time.
    fn fails_once(&self, step: &'static str, id: i64) -> bool {
        self.failed.lock().unwrap().insert((step, id))
    }

    /// Takes a while, so that something can happen meanwhile.
    async fn pause(&self) {
        sleep(Duration::from_millis(self.work.manner.pause)).await;
    }

    async fn at(&self, point: impl Into<String>) {
        Said::At(point.into()).say();
        self.pause().await;
    }

    async fn ran(&self, what: &str, again: bool) {
        let what = what.into();
        Said::Ran { what, again }.say();
        self.pause().await;
    }

    async fn write(&self, tx: &mut D::Tx, step: &str, rows: &[Row]) -> Result<()> {
        self.at(step).await;
        self.db.write(tx, step, rows).await?;
        self.at(format!("{step} written")).await;
        Ok(())
    }

    async fn send<K>(&self, step: &str, items: &[Item<K>], again: bool) {
        self.at(step).await;
        if !items.is_empty() {
            let (step, ids) = (step.into(), items.iter().map(|item| item.id).collect());
            Said::Sent { step, again, ids }.say();
        }
        self.at(format!("{step} sent")).await;
    }
}
