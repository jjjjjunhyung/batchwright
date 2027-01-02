//! What the explorer found in the engine, each as a small test of its own.

use batchwright::store::Cause;
use batchwright::{Error, ErrorKind, Job, Report, Result};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::time::Duration;
use tokio::time::sleep;

/// Writes the numbers 1 to 7 in chunks of 3.
async fn import(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("import", "1"), async |cx| {
        let orders = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        orders
            .write(async |tx, items| {
                for n in items {
                    tx.insert("orders", *n, "new").await?;
                }
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

/// Two steps, one after the other.
async fn two_steps(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("steps", "1"), async |cx| {
        let first = cx.step("first");
        first.tx(async |tx| tx.insert("rows", 1, "").await).await?;
        let second = cx.step("second");
        second.tx(async |tx| tx.insert("rows", 2, "").await).await?;
        Ok(())
    })
    .await
}

/// Two parts at the same time, with two steps in each of them.
async fn parts(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("parts", "1"), async |cx| {
        let files = cx.step("files").parts(async || Ok(vec![10, 20]));
        files
            .each(2, async |part, file: i64| {
                let load = part.step("load");
                load.tx(async |tx| tx.insert("rows", file, "").await)
                    .await?;
                let sum = part.step("sum");
                sum.tx(async |tx| tx.insert("sums", file, "").await).await?;
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

/// Starts `a`, and `b` a second later.
async fn start_both<F>(program: F, a: Process, b: Process) -> [End<Report<()>>; 2]
where
    F: AsyncFn(Process) -> Result<Report<()>, Error>,
{
    let later = async {
        sleep(Duration::from_secs(1)).await;
        b.start(&program).await
    };
    tokio::join!(a.start(&program), later).into()
}

/// `a` loses its part and does not hear of it from a heartbeat before it writes. Then every row is
/// there already, and it blames the first item instead of finding out that the part has another
/// owner. The same can happen after an outage that was longer than the lease.
#[tokio::test(start_paused = true)]
async fn r21_no_item_is_to_blame_when_the_part_was_lost() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("take", 2, Fault::FreezeAfter(50));
    let [a, b] = start_both(import, a, sim.process("b")).await;
    b.completed();
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
    a.completed();
}

/// `a` loses its part while its function takes long and its heartbeats have no answer. So a row is there already when it
/// writes it. Then a failover takes back what `b` has done, and also that the part belongs to `b`. If `a` has blamed an
/// item by then, nothing in the database contradicts it.
///
/// It is the first call that takes long, or the last one before the item is to blame: the second.
#[tokio::test(start_paused = true)]
async fn r21_no_item_is_to_blame_for_a_row_that_a_failover_takes_back() {
    let mut wrong = vec![];
    for n in 0..360 {
        let (seed, long, ms) = (n % 3, 1 + n % 2, n / 6 + 30);
        let calls = Cell::new(0);
        let import = async |p: Process| {
            p.job(Job::new("import", "1"), async |cx| {
                let orders = cx.step("load").read(p.numbers(1..=3)).chunks(1);
                let insert = async |tx: &mut SimTx, items: &[i64]| {
                    calls.set(calls.get() + 1);
                    if calls.get() < long {
                        tx.fail(Cause::Data).await?;
                    }
                    if calls.get() == long {
                        for _ in 0..2 {
                            sleep(Duration::from_secs(15)).await;
                            tx.get("orders", 0).await?;
                        }
                        sleep(Duration::from_secs(1)).await;
                    }
                    tx.insert("orders", items[0], "new").await
                };
                orders.max_rejects(3).write(insert).await?;
                Ok(())
            })
            .await
        };
        let sim = Sim::new(seed);
        let (a, b) = (sim.process("a"), sim.process("b"));
        let a = a.on("beat", 2, Fault::HangBefore);
        let a = a.on("beat", 3, Fault::HangBefore);
        let failover = async {
            sleep(Duration::from_secs(29)).await;
            let before = sim.commits();
            sleep(Duration::from_millis(2_000 + ms)).await;
            // All that `b` has committed since then: that it has the part, its chunks, and the end.
            sim.failover((sim.commits() - before) as usize);
        };
        tokio::join!(start_both(&import, a, b), failover);
        sim.process("c").start(import).await.completed();
        let mut rows = sim.keys("orders");
        rows.sort();
        if !sim.rejects().is_empty() || rows != [1, 2, 3] {
            wrong.push((seed, long, ms, rows));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// The start ended as failed. It does not try again after it was asked to stop, because nobody
/// knows how long that takes. Nothing of the chunk stays, and the next start writes it.
#[tokio::test(start_paused = true)]
async fn r29_a_passing_error_after_a_stop_ends_the_start_as_stopped() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("begin", 1, Fault::Stop);
    let a = a.on("commit", 1, Fault::FailBefore(Cause::Passing));
    let error = a.start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!(sim.starts()[0].ending, Some("stopped"));
    assert!(sim.keys("orders").is_empty() && sim.leases()[0].owner == 0);
    sim.process("b").start(import).await.completed();
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
}

/// A part is given back with a single try. If that fails, the next start has to wait for the lease,
/// and the owner counts as vanished.
#[tokio::test(start_paused = true)]
async fn r29_a_part_is_given_back_although_the_first_try_fails() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("begin", 1, Fault::Stop);
    let a = a.on("release", 1, Fault::FailBefore(Cause::Passing));
    assert_eq!(a.start(import).await.error().kind(), ErrorKind::Stopped);
    assert_eq!(sim.leases()[0].owner, 0);
}

/// The answer to `open` is lost, and when `a` asks again the run is completed. It returns the value,
/// but its row stays the way it was, as if the process had vanished.
#[tokio::test(start_paused = true)]
async fn r5_a_start_that_finds_the_run_completed_has_an_ending() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("open", 1, Fault::HangAfter);
    let [a, b] = start_both(import, a, sim.process("b")).await;
    b.completed();
    assert!(a.ok().already_completed);
    let endings: Vec<_> = sim.starts().iter().map(|start| start.ending).collect();
    assert_eq!(endings, [Some("completed"), Some("completed")]);
}

/// A failover takes away all three commits of the first step while the second one begins. Nothing
/// in the database says any more that there was a first step, and the run is completed without it.
#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_without_a_step_that_a_failover_took_away() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("take", 3, Fault::Failover(3));
    // This one may fail, and then the next one has to carry on.
    a.start(two_steps).await;
    sim.process("b").start(two_steps).await.completed();
    let mut rows = sim.keys("rows");
    rows.sort();
    assert_eq!(rows, [1, 2]);
}

/// The same at the very end. Only the program still knows that there was a step.
#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_without_its_last_step() {
    let program = async |p: Process| {
        p.job(Job::new("steps", "1"), async |cx| {
            let only = cx.step("only");
            only.tx(async |tx| tx.insert("rows", 1, "").await).await?;
            Ok(())
        })
        .await
    };
    let sim = Sim::new(1);
    let a = sim.process("a").on("finish", 1, Fault::Failover(3));
    let error = a.start(program).await.error();
    assert!(error.to_string().contains("`only`"), "{error}");
    sim.process("b").start(program).await.completed();
    assert_eq!(sim.keys("rows"), [1]);
}

/// A failover takes away the last commit of a step inside of a part. The part is saved as done all
/// the same, so no start ever comes back to that step, and the run can never be completed.
#[tokio::test(start_paused = true)]
async fn r4_a_part_is_not_done_while_a_step_in_it_is_not() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("begin", 5, Fault::Failover(1));
    a.start(parts).await;
    sim.process("b").start(parts).await.completed();
}

/// The lease of a part runs out while the database is away. The process then takes the part a
/// second time, although it still works on it, and its two tries get in each other's way. Whether it
/// does depends on what comes first when the database is back: this, or the heartbeat.
#[tokio::test(start_paused = true)]
async fn r11_a_process_does_not_take_a_part_it_still_works_on() {
    for tenths in 0..50 {
        let sim = Sim::new(1);
        let calls = RefCell::new(vec![]);
        let program = async |p: Process| {
            p.job(Job::new("parts", "1"), async |cx| {
                let files = cx.step("files").parts(async || Ok(vec![10, 20]));
                files
                    .each(2, async |part, file: i64| {
                        calls.borrow_mut().push(file);
                        let quick = Duration::from_millis(100 * tenths);
                        let slow = Duration::from_secs(60);
                        sleep(if file == 10 { quick } else { slow }).await;
                        part.tx(async |tx| tx.insert("rows", file, "").await)
                            .await?;
                        Ok(())
                    })
                    .await?;
                Ok(())
            })
            .await
        };
        let a = sim.process("a").on("begin", 1, Fault::Outage(45));
        a.start(program).await.completed();
        assert_eq!(*calls.borrow(), [10, 20], "after {tenths} tenths");
    }
}

/// `a` is frozen after it heard that there is no first step yet. Meanwhile `b` does this step,
/// begins the second one and is killed. `a` could take over, but it does not ask again: it takes
/// the first step for a new one, and fails.
#[tokio::test(start_paused = true)]
async fn r8_a_step_that_another_process_has_done_is_not_new() {
    let sim = Sim::new(1);
    let a = sim
        .process("a")
        .on("unfinished", 1, Fault::FreezeBefore(20));
    let b = sim.process("b").on("take", 4, Fault::DieBefore);
    let [a, b] = start_both(two_steps, a, b).await;
    assert!(b.died());
    a.completed();
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! { "found.rs":
        r21_no_item_is_to_blame_when_the_part_was_lost
        r21_no_item_is_to_blame_for_a_row_that_a_failover_takes_back
    }
}
