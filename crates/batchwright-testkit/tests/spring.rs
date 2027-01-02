//! The defects of Spring Batch 6 from the end of docs/rules.md, one test for each.
//!
//! The comment of a test says what happened there. The test puts batchwright into the same situation.

use batchwright::store::Cause;
use batchwright::{Error, ErrorKind, Job, Report, Result};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::time::Duration;

/// Loads 1 to 7 in chunks of 3. The test brings the function that writes them.
async fn load(
    p: Process,
    max_rejects: u64,
    write: impl AsyncFn(&mut SimTx, &[i64]) -> Result<()>,
) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let items = items.max_rejects(max_rejects).map(async |n| {
            assert!(p.points().len() < 1000, "it goes round in circles");
            p.point("work").await?;
            Ok(n)
        });
        items.write(write).await?;
        Ok(())
    })
    .await
}

/// Writes the items, except that the database refuses the bad ones. It does not mind if a row is
/// written twice, so that a test can notice it.
async fn write(tx: &mut SimTx, items: &[i64], bad: &[i64]) -> Result<()> {
    for n in items {
        if bad.contains(n) {
            tx.fail(Cause::Data).await?;
        }
        tx.upsert("rows", *n, "").await?;
    }
    Ok(())
}

/// Loads 1 to 7, and nothing is wrong with any of them.
async fn import(p: Process) -> Result<Report<()>, Error> {
    let written = async |tx: &mut SimTx, items: &[i64]| {
        write(tx, items, &[]).await?;
        p.point("written").await
    };
    load(p.clone(), 0, written).await
}

/// Checks that everything that is saved belongs together, and returns the position: the rows, each
/// written once, the items that were set aside, and the counts.
fn saved(sim: &Sim, bad: &[i64]) -> i64 {
    let parts = sim.parts();
    let Some(part) = parts.first() else {
        assert!(sim.keys("rows").is_empty());
        return 0;
    };
    let last = part.position.as_ref().map_or(0, |p| p.as_i64().unwrap());
    let (bad, good): (Vec<i64>, Vec<i64>) = (1..=last).partition(|n| bad.contains(n));
    assert_eq!(sim.keys("rows"), good);
    assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    let rejects = sim.rejects().into_iter().map(|r| r.position);
    assert_eq!(rejects.collect::<Vec<_>>(), bad);
    let counts = (part.counts.read, part.counts.written, part.counts.rejected);
    assert_eq!(counts, (last as u64, good.len() as u64, bad.len() as u64));
    last
}

/// The position was moved in a `finally`, so it was saved although the chunk had failed.
#[tokio::test(start_paused = true)]
async fn spring_2de325d1b_the_position_stays_when_a_chunk_fails() {
    let sim = Sim::new(1);
    let failed = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("written", 2, failed);
    a.start(import).await.error();
    assert_eq!(saved(&sim, &[]), 3);
    sim.process("b").start(import).await.completed();
    assert_eq!(saved(&sim, &[]), 7);
}

/// A chunk that was rolled back took back the version in the table, but not the one the process
/// knew. The next save did not fit, and the stop ended in an error.
#[tokio::test(start_paused = true)]
async fn spring_5120_a_stop_after_a_rollback_ends_as_stopped() {
    let sim = Sim::new(1);
    let lost = Fault::FailBefore(Cause::Passing);
    let a = sim.process("a").on("written", 2, lost);
    let error = a.on("written", 3, Fault::Stop).start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert_eq!(sim.starts()[0].ending, Some("stopped"));
    assert_eq!(saved(&sim, &[]), 6);
    let stopped = sim.elapsed();
    sim.process("b").start(import).await.completed();
    assert_eq!(saved(&sim, &[]), 7);
    assert!(sim.elapsed() - stopped < Duration::from_secs(1));
}

/// The counts and the state of the step were not saved in the transaction of the chunk. Here the
/// process is killed everywhere, and what is there has to fit at once, not only in the end.
#[tokio::test(start_paused = true)]
async fn spring_5199_the_position_belongs_to_the_rows_at_every_moment() {
    let whole = Sim::new(1).process("a");
    whole.start(import).await.completed();
    for number in 1..=whole.points().len() {
        for fault in [Fault::DieBefore, Fault::DieAfter] {
            let sim = Sim::new(1);
            let a = sim.process("a").at(number, fault);
            assert!(a.start(import).await.died());
            saved(&sim, &[]);
            sim.process("b").start(import).await.completed();
            assert_eq!(saved(&sim, &[]), 7);
        }
    }
}

/// Each item was written alone to find the bad one, and then again together with the others. The
/// same happened in #5247.
#[tokio::test(start_paused = true)]
async fn spring_5210_looking_for_the_bad_item_writes_nothing_twice() {
    let sim = Sim::new(1);
    let bad = async |tx: &mut SimTx, items: &[i64]| write(tx, items, &[5]).await;
    let a = sim.process("a");
    a.start(async |p| load(p, 1, bad).await).await.completed();
    assert_eq!(saved(&sim, &[5]), 7);
}

/// The session kept the rejected item, and every write after it failed as well. The same happened
/// in #5377.
#[tokio::test(start_paused = true)]
async fn spring_5361_a_rejected_item_does_not_spoil_the_ones_after_it() {
    let sim = Sim::new(1);
    let bad = async |tx: &mut SimTx, items: &[i64]| write(tx, items, &[1, 4]).await;
    let a = sim.process("a");
    a.start(async |p| load(p, 2, bad).await).await.completed();
    assert_eq!(saved(&sim, &[1, 4]), 7);
}

/// The writer tried again by itself. The second time it returned without an error, but its
/// transaction could only be rolled back. The chunk counted as written.
#[tokio::test(start_paused = true)]
async fn spring_5509_a_chunk_is_not_lost_when_the_writer_tries_again_itself() {
    let sim = Sim::new(1);
    let again = async |tx: &mut SimTx, items: &[i64]| {
        if items.contains(&5) {
            let _ = tx.fail(Cause::Passing).await;
        }
        let _ = write(tx, items, &[]).await;
        Ok(())
    };
    let a = sim.process("a");
    a.start(async |p| load(p, 0, again).await).await.error();
    assert_eq!(saved(&sim, &[]), 3);
    sim.process("b").start(import).await.completed();
    assert_eq!(saved(&sim, &[]), 7);
}

/// While it looked for the bad item, something else failed. The rest of the chunk was forgotten,
/// and the step completed.
#[tokio::test(start_paused = true)]
async fn spring_5558_a_failure_while_looking_for_the_bad_item_loses_nothing() {
    for failing in 2.. {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let closed = async |tx: &mut SimTx, items: &[i64]| {
            calls.set(calls.get() + usize::from((4..=6).contains(&items[0])));
            if calls.get() == failing {
                Err("the shop is closed")?;
            }
            write(tx, items, &[5]).await
        };
        let a = sim.process("a");
        let end = a.start(async |p| load(p, 1, closed).await).await;
        if calls.get() < failing {
            end.completed();
            assert!(failing > 4, "it did not look for the item");
            break;
        }
        let text = format!("{:?}", end.error());
        assert!(text.contains("the shop is closed"), "{text}");
        // 4 is written on its own, and 6 after 5 was set aside.
        assert!([3, 4].contains(&saved(&sim, &[5])));
        let open = async |tx: &mut SimTx, items: &[i64]| write(tx, items, &[5]).await;
        let b = sim.process("b");
        b.start(async |p| load(p, 1, open).await).await.completed();
        assert_eq!(saved(&sim, &[5]), 7);
    }
}

/// The position had moved before the commit failed, and the next start left the chunk out.
#[tokio::test(start_paused = true)]
async fn spring_5594_a_failed_commit_does_not_skip_the_chunk() {
    for fault in Fault::all() {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 2, fault.clone());
        a.start(import).await;
        saved(&sim, &[]);
        sim.process("b").start(import).await.completed();
        assert_eq!(saved(&sim, &[]), 7, "{fault}");
    }
}

/// An item that was set aside did not move the position, so the next start had it once more.
#[tokio::test(start_paused = true)]
async fn spring_5599_an_item_that_was_set_aside_is_not_worked_on_again() {
    let sim = Sim::new(1);
    let worked_on = RefCell::new(vec![]);
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            let items = items.max_rejects(1).map(async |n| {
                worked_on.borrow_mut().push(n);
                match n {
                    3 => Err("not wanted")?,
                    n => Ok(n),
                }
            });
            items
                .write(async |tx, items| write(tx, items, &[]).await)
                .await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(load).await.died());
    assert_eq!(saved(&sim, &[3]), 3);
    worked_on.borrow_mut().clear();
    sim.process("b").start(load).await.completed();
    assert_eq!(*worked_on.borrow(), [4, 5, 6, 7]);
    assert_eq!(saved(&sim, &[3]), 7);
}

/// What a chunk had changed in memory stayed when the chunk failed, and was saved in the end. Here
/// it is the first chunk of a start, once at the beginning and once in the middle.
#[tokio::test(start_paused = true)]
async fn spring_1145_a_first_chunk_that_failed_leaves_nothing_behind() {
    for point in ["page", "work", "written", "commit"] {
        let sim = Sim::new(1);
        let failed = Fault::FailBefore(Cause::Other);
        let a = sim.process("a").on(point, 1, failed.clone());
        a.start(import).await.error();
        assert_eq!(saved(&sim, &[]), 0);
        let b = sim.process("b").on("commit", 1, Fault::DieAfter);
        assert!(b.start(import).await.died());
        let c = sim.process("c").on(point, 1, failed);
        c.start(import).await.error();
        assert_eq!(saved(&sim, &[]), 3);
        sim.process("d").start(import).await.completed();
        assert_eq!(saved(&sim, &[]), 7);
    }
}

/// The loop ended when the process was interrupted, and the step was completed although it had not
/// read everything.
#[tokio::test(start_paused = true)]
async fn spring_5639_a_start_that_was_stopped_is_not_completed() {
    for point in ["page", "work", "written", "commit"] {
        let sim = Sim::new(1);
        let a = sim.process("a").on(point, 1, Fault::Stop);
        let error = a.start(import).await.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
        assert!(!sim.completed() && !sim.parts()[0].done);
        assert!((3..7).contains(&saved(&sim, &[])));
        sim.process("b").start(import).await.completed();
        assert_eq!(saved(&sim, &[]), 7);
    }
}

/// Something that ran after the write failed, and nobody was told. The transaction could only be
/// rolled back, but the step went on as if the rows were there.
#[tokio::test(start_paused = true)]
async fn spring_5665_a_spoiled_transaction_does_not_count_as_written() {
    let sim = Sim::new(1);
    let spoiled = async |tx: &mut SimTx, items: &[i64]| {
        write(tx, items, &[]).await?;
        if items.contains(&5) {
            let _ = tx.fail(Cause::Other).await;
        }
        Ok(())
    };
    let a = sim.process("a");
    a.start(async |p| load(p, 0, spoiled).await).await.error();
    assert_eq!(saved(&sim, &[]), 3);
    sim.process("b").start(import).await.completed();
    assert_eq!(saved(&sim, &[]), 7);
}

/// When a chunk had failed once and was tried again, nobody asked any more whether the bad item can
/// be set aside.
#[tokio::test(start_paused = true)]
async fn spring_5686_a_retry_does_not_go_past_the_limit() {
    for limit in [0, 1] {
        let sim = Sim::new(1);
        let first = Cell::new(true);
        let twice = async |tx: &mut SimTx, items: &[i64]| {
            if items.contains(&5) && first.replace(false) {
                tx.fail(Cause::Passing).await?;
            }
            write(tx, items, &[5]).await
        };
        let a = sim.process("a");
        let end = a.start(async |p| load(p, limit, twice).await).await;
        if limit == 1 {
            end.completed();
            assert_eq!(saved(&sim, &[5]), 7);
        } else {
            let text = format!("{:?}", end.error());
            assert!(text.contains("the item at 5"), "{text}");
            assert_eq!(saved(&sim, &[5]), 4);
        }
        assert!(!first.get());
    }
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! {
        spring_5210_looking_for_the_bad_item_writes_nothing_twice
        spring_5361_a_rejected_item_does_not_spoil_the_ones_after_it
        spring_5558_a_failure_while_looking_for_the_bad_item_loses_nothing
        spring_5686_a_retry_does_not_go_past_the_limit
    }
}
