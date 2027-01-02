//! The checks of `batchwright_testkit::conformance` on the store that the crate has for programs without a database, and what else it
//! does.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::store::{RunQuery, Store};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Result, bad, not_sent};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::Database;
use batchwright_testkit::random::{self, Setting};
use batchwright_testkit::records::records;
use serde_json::Value;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::sleep;

/// What the functions of a job have written.
type Rows = Arc<Mutex<Vec<i64>>>;

#[derive(Default)]
struct InMemory {
    store: Memory,
    rows: Rows,
    /// The rows that somebody has put into a transaction, which is at this address. They are gone when the transaction has forgotten them.
    new: Mutex<Vec<(usize, Weak<i64>)>>,
}

impl InMemory {
    /// Whether a row is there for a transaction.
    fn has(&self, tx: &MemoryTx, row: i64) -> bool {
        let mut new = self.new.lock().unwrap();
        new.retain(|(_, row)| row.strong_count() > 0);
        let at = address(tx);
        let is_new =
            |(tx, its): &(usize, Weak<i64>)| *tx == at && its.upgrade().as_deref() == Some(&row);
        new.iter().any(is_new) || self.rows.lock().unwrap().contains(&row)
    }
}

/// Nobody moves a transaction while a writer works in it.
fn address(tx: &MemoryTx) -> usize {
    std::ptr::from_ref(tx) as usize
}

/// In real time: a call takes none, so a clock that only goes on when nobody has anything to do would stand still.
async fn database() -> Option<InMemory> {
    Some(InMemory::default())
}

impl Database for InMemory {
    type Store = Memory;

    async fn process(&self) -> Memory {
        self.store.clone()
    }

    async fn put(&self, tx: &mut MemoryTx, row: i64) -> Result<()> {
        if self.has(tx, row) {
            return Err(bad(format!("the row {row} is there already")));
        }
        let (rows, row) = (Arc::clone(&self.rows), Arc::new(row));
        let new = (address(tx), Arc::downgrade(&row));
        self.new.lock().unwrap().push(new);
        tx.on_commit(move || rows.lock().unwrap().push(*row));
        Ok(())
    }

    async fn put_behind(&self, tx: &mut MemoryTx, row: i64, other: i64) -> Result<bool> {
        if !self.has(tx, other) {
            return Err(bad(format!("the row {other} is missing")));
        }
        self.put(tx, row).await?;
        Ok(true)
    }

    async fn put_late(&self, _: &mut MemoryTx) -> Result<bool> {
        Ok(false)
    }

    async fn end(&self, _: &mut MemoryTx, _: bool) {
        unreachable!("nobody can end it")
    }

    async fn rows(&self) -> Vec<i64> {
        let mut rows = self.rows.lock().unwrap().clone();
        rows.sort_unstable();
        rows
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        self.store.rows(name)
    }

    async fn set_version(&self, _: Option<i32>) {
        unreachable!("there is only one")
    }

    async fn set_additions(&self, _: i32) {
        unreachable!("there is only one version")
    }

    async fn make_older(&self) {
        unreachable!("there is only one version")
    }

    async fn prepare(_: &Memory) -> Result<(), Error> {
        unreachable!("there is nothing to make")
    }

    async fn set_state(&self, _: i64, _: &'static str) {
        unreachable!("nobody else can change a run")
    }

    async fn forget_totals(&self, _: i64) {
        // They are always added up.
    }

    async fn remove(self) {}
}

conformance!(database, without a server);

fn write(rows: &Rows, tx: &mut MemoryTx, items: &[i64]) {
    let (rows, items) = (Arc::clone(rows), items.to_vec());
    tx.on_commit(move || rows.lock().unwrap().extend(items));
}

/// Two parts, each with a step inside of it that writes, a bad item, and one that is sent and fails the first time.
async fn work(cx: Cx<MemoryTx>, rows: &Rows, fails: &Cell<bool>) -> Result<u64> {
    let parts = cx.step("files").parts(async || Ok(vec![0, 100]));
    let each = async |part: Part<MemoryTx>, first: i64| {
        let items = part
            .step("load")
            .read(records(first + 1..=first + 7))
            .chunks(3);
        let items = items.max_rejects(1).map(async |n| match n % 100 {
            5 => Err(format!("{n} is a bad one").into()),
            _ => Ok(n),
        });
        let write = async |tx: &mut MemoryTx, items: &[i64]| {
            write(rows, tx, items);
            match items.contains(&106) && fails.replace(false) {
                true => Err("something is wrong")?,
                false => Ok(()),
            }
        };
        items.write(write).await?;
        Ok(())
    };
    Ok(parts.each(2, each).await?.written)
}

/// The first start fails, and the next one goes on where it was. Whoever looks at the run sees all of it.
#[tokio::test(start_paused = true)]
async fn a_job_runs_without_a_database() {
    let (store, rows, fails) = (Memory::new(), Rows::default(), Cell::new(true));
    let start = async || {
        let job = Job::new("import", "2026-12-31");
        job.run(&store, async |cx| work(cx, &rows, &fails).await)
            .await
    };
    let error = start().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
    let written = rows.lock().unwrap().len();
    assert!((1..12).contains(&written), "{written}");
    let report = start().await.unwrap();
    assert_eq!((report.value, report.already_completed), (12, false));
    let mut all = rows.lock().unwrap().clone();
    all.sort_unstable();
    assert_eq!(all, [1, 2, 3, 4, 6, 7, 101, 102, 103, 104, 106, 107]);
    assert!(start().await.unwrap().already_completed);

    let runs = store.runs(&RunQuery::new()).await.unwrap();
    assert_eq!((runs.len(), &*runs[0].state), (1, "completed"));
    let rejects = store.rejects(runs[0].run, 0, 10).await.unwrap();
    let rejects: BTreeSet<_> = rejects.into_iter().map(|reject| reject.reason).collect();
    assert_eq!(
        rejects,
        ["105 is a bad one", "5 is a bad one"]
            .map(String::from)
            .into()
    );
}

/// Two starts at the same time share the parts, and nothing is written twice.
#[tokio::test(start_paused = true)]
async fn two_starts_share_a_run_without_a_database() {
    let (store, rows) = (Memory::new(), Rows::default());
    let start = async || {
        let work = async |cx: Cx<MemoryTx>| {
            let parts = cx.step("parts").parts(async || Ok((0..50).collect()));
            let each = async |part: Part<MemoryTx>, n: i64| {
                sleep(Duration::from_millis(10)).await;
                let work = async |tx: &mut MemoryTx| {
                    write(&rows, tx, &[n]);
                    Ok(())
                };
                Ok(part.tx(work).await?)
            };
            parts.each(3, each).await?;
            Ok(())
        };
        Job::new("job", 1).run(&store, work).await
    };
    let (first, second) = tokio::join!(start(), start());
    assert!(first.is_ok() && second.is_ok(), "{first:?} {second:?}");
    let mut all = rows.lock().unwrap().clone();
    all.sort_unstable();
    assert_eq!(all, (0..50).collect::<Vec<_>>());
}

/// Nothing of a transaction happens that is not committed.
#[tokio::test(start_paused = true)]
async fn what_was_to_be_done_at_the_end_does_not_happen_without_one() {
    let (store, rows, tries) = (Memory::new(), Rows::default(), Cell::new(0));
    let work = async |cx: Cx<MemoryTx>| {
        let work = async |tx: &mut MemoryTx| {
            write(&rows, tx, &[tries.replace(tries.get() + 1)]);
            match tries.get() {
                3 => Ok(()),
                _ => Err(batchwright::passing("busy")),
            }
        };
        Ok(cx.step("step").tx(work).await?)
    };
    let _ = Job::new("job", 1).run(&store, work).await.unwrap();
    assert_eq!(*rows.lock().unwrap(), [2]);
}

/// 100,000 parts are taken one after the other. This would take minutes if somebody looked at all of them each time.
#[tokio::test(start_paused = true)]
async fn a_step_can_have_many_parts_without_a_database() {
    let since = std::time::Instant::now();
    let (store, sum) = (Memory::new(), Cell::new(0));
    let work = async |cx: Cx<MemoryTx>| {
        let parts = cx.step("parts").parts(async || Ok((1..=100_000).collect()));
        let each = async |part: Part<MemoryTx>, n: i64| {
            let add = async |_| {
                sum.set(sum.get() + n);
                Ok(())
            };
            Ok(part.run(add).await?)
        };
        parts.each(4, each).await?;
        let send = async |_: &[i64], _| Err::<(), _>(not_sent("there is nobody"));
        let failed = cx
            .step("send")
            .read(records(1..=3))
            .send(Doubt::Record, send)
            .await;
        cx.go_on_without(failed.expect_err("nobody takes it"))
            .await?;
        Ok(())
    };
    let _ = Job::new("job", 1).run(&store, work).await.unwrap();
    assert_eq!(sum.get(), 100_000 * 100_001 / 2);
    assert!(
        since.elapsed() < Duration::from_secs(60),
        "{:?}",
        since.elapsed()
    );
}

/// A test of a server can have a paused clock, so that nothing in it takes long. A job that `spawn` has started there has to come to an
/// end as well, and here it only waits for 10 milliseconds before it tries something again. It can run into a time limit, because the clock
/// runs ahead while it works.
#[test]
fn a_job_beside_others_ends_although_the_clock_is_paused() {
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let work = async |cx: Cx<MemoryTx>| {
                let ask = async |again| match again {
                    true => Ok(()),
                    false => Err(batchwright::passing("the service is busy")),
                };
                Ok(cx.step("ask").run(ask).await?)
            };
            let _ = Job::new("job", 1).spawn(&Memory::new(), work).await;
        });
        let _ = send.send(());
    });
    // Of the real clock.
    let ended = receive.recv_timeout(Duration::from_secs(10));
    ended.expect("the job comes to no end");
}

/// A few random jobs that are always the same ones. See `batchwright_testkit::random` for how to run more of them.
#[tokio::test(start_paused = true)]
async fn r16_random_jobs_write_every_item_once() {
    let database = async |_| database().await;
    random::write::write(random::seeds(1000), &Setting::in_memory(), database).await;
}

/// The same for jobs that send, with a receiver that remembers what it got.
#[tokio::test(start_paused = true)]
async fn r22_random_jobs_send_every_item_as_they_say() {
    let database = async |_| database().await;
    random::send::send(random::seeds(1000), &Setting::in_memory(), database).await;
}

/// The same for both, with several processes for each, of which some vanish.
#[test]
fn r11_random_jobs_are_done_by_several_processes() {
    random::many::many(random::seeds(40), 400, database);
}
