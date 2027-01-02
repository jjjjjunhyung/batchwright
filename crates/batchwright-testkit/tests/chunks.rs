//! Chunks: R16 to R21 of docs/rules.md.

use batchwright::store::Cause;
use batchwright::{
    BoxError, Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result,
    Source, Step, bad, fatal, pages, passing,
};
use batchwright_testkit::budget;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Point, Process};
use batchwright_testkit::records::{Records, RecordsReader, records};
use batchwright_testkit::sim::{Sim, SimError, SimTx};
use futures_util::FutureExt;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::error::Error as StdError;
use std::future::{pending, poll_fn, ready};
use std::net::ToSocketAddrs;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use std::{fmt, io};
use tokio::sync::Notify;
use tokio::task::{LocalSet, block_in_place, spawn_local};
use tokio::time::{Instant, sleep, timeout};

/// Runs a job with the one step `load`.
async fn one_step(
    p: &Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        work(cx.step("load")).await?;
        Ok(())
    })
    .await
}

/// The same as the only thing a process does.
async fn start(
    p: Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> End<Report<()>> {
    p.start(async |p| one_step(&p, work).await).await
}

async fn insert(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// Writes 1 to 7 in chunks of 3.
async fn import(p: Process) -> Result<Report<()>, Error> {
    one_step(&p, async |step| {
        let items = step.read(p.numbers(1..=7)).chunks(3);
        items
            .write(async |tx, items| {
                insert(tx, items).await?;
                p.point("written").await
            })
            .await
    })
    .await
}

/// The positions of the items that were set aside.
fn rejected(sim: &Sim) -> Vec<i64> {
    let rejects = sim.rejects().into_iter();
    rejects.map(|r| r.position.as_i64().unwrap()).collect()
}

fn read_written_rejected(sim: &Sim) -> (u64, u64, u64) {
    let counts = sim.parts()[0].counts;
    (counts.read, counts.written, counts.rejected)
}

// ----- R16 -----

/// Reads 1 to 14 in chunks of 3. The function of an item leaves out 3 and fails for 6, the database
/// refuses 8 at the end of the transaction, and 10 cannot be read. The later an item was read, the
/// sooner its function is done.
async fn mixed(p: Process) -> Result<Report<()>, Error> {
    one_step(&p, async |step| {
        let items = step.read(records(1..=14).broken([10]));
        let items = items.chunks(3).at_once(5).max_rejects(3);
        let items = items.filter_map(async |n| {
            sleep(Duration::from_millis(20 - n as u64)).await;
            match n {
                3 => Ok(None),
                6 => Err("6 is not wanted")?,
                n => Ok(Some(n)),
            }
        });
        items
            .write(async |tx, items| {
                if items.contains(&8) {
                    tx.insert_deferred("taken", 8, "").await?;
                }
                insert(tx, items).await
            })
            .await
    })
    .await
}

fn take_8(sim: &Sim) {
    sim.put("taken", 8, "");
}

/// Checks that the rows, the rejects and the counts belong to the position, and returns it.
fn agreed_position(sim: &Sim) -> i64 {
    let position = sim.parts()[0].position.clone();
    let last = position.map_or(0, |position| position.as_i64().unwrap());
    let until = |all: &[i64]| all.iter().copied().filter(|n| *n <= last).collect();
    let rows: Vec<i64> = until(&[1, 2, 4, 5, 7, 9, 11, 12, 13, 14]);
    let rejects: Vec<i64> = until(&[6, 8, 10]);
    assert_eq!(sim.keys("rows"), rows);
    assert_eq!(rejected(sim), rejects);
    let counts = (last as u64, rows.len() as u64, rejects.len() as u64);
    assert_eq!(read_written_rejected(sim), counts);
    last
}

/// Takes one commit back after another, to see what each of them had left.
#[tokio::test(start_paused = true)]
async fn r16_data_position_counts_and_rejects_are_saved_in_one_transaction() {
    let sim = Sim::new(1);
    take_8(&sim);
    sim.process("a").start(mixed).await.completed();
    let mut positions = vec![];
    while !sim.parts().is_empty() {
        positions.push(agreed_position(&sim));
        sim.failover(1);
    }
    positions.dedup();
    // What is before a bad item is saved first, and that item with the next one. So the chunk of 7 to 9 has two saves.
    assert_eq!(positions, [14, 12, 9, 7, 6, 3, 0]);
}

/// The item 5 cannot be used, wherever this turns out, or the source breaks off before it. The
/// functions of 1 to 4 are not called again, and the next start begins with 5.
#[tokio::test(start_paused = true)]
async fn r16_what_was_read_before_a_failure_is_saved_first() {
    for place in ["read", "work", "write", "next"] {
        let load = async |p: Process, works: bool| {
            one_step(&p, async |step| {
                let is_bad = |n: i64, here: &str| n == 5 && place == here && !works;
                let broken = (1..=7).filter(|n| is_bad(*n, "read"));
                let source = Listed(p.clone(), records(1..=7).broken(broken));
                let items = step.read(source).chunks(6).map(async |n| {
                    p.point("work").await?;
                    match is_bad(n, "work") {
                        true => Err(format!("{n} is not wanted"))?,
                        false => Ok(n),
                    }
                });
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    if items.iter().any(|n| is_bad(*n, "write")) {
                        tx.fail(Cause::Data).await?;
                    }
                    insert(tx, items).await
                };
                items.write(write).await
            })
            .await
        };
        let sim = Sim::new(1);
        let mut a = sim.process("a");
        if place == "next" {
            a = a.on("next", 5, Fault::FailBefore(Cause::Other));
        }
        let error = a.start(async |p| load(p, false).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4], "{place}");
        assert_eq!(sim.parts()[0].position, Some(4.into()));
        assert_eq!(read_written_rejected(&sim), (4, 4, 0));

        let b = sim.process("b");
        b.start(async |p| load(p, true).await).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
        let worked = b.points().iter().filter(|p| p.name == "work").count();
        assert_eq!(worked, 3, "{place}");
    }
}

#[test]
fn r16_every_item_has_its_effect_once_whatever_happens() {
    let explorer = Explorer::new(mixed, |sim: &Sim, _: &Case| {
        assert_eq!(agreed_position(sim), 14);
    });
    explorer.setup(take_8).run();
}

/// The page has all seven of them, and as many may be worked on at the same time. But a function
/// that was begun for the next chunk would stand still while this one is written, and could hold
/// what the writer waits for.
#[tokio::test(start_paused = true)]
async fn r16_the_position_is_never_the_one_of_an_item_that_was_only_read_ahead() {
    let sim = Sim::new(1);
    let begun = Cell::new(0);
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    let end = start(a.clone(), async |step| {
        let items = step.read(a.numbers(1..=7)).chunks(3).at_once(7);
        let items = items.map(async |n| {
            begun.set(begun.get() + 1);
            sleep(Duration::from_secs(1)).await;
            Ok(n)
        });
        items.write(insert).await
    });
    assert!(end.await.died());
    assert_eq!(begun.get(), 3, "the others wait until these are written");
    assert_eq!(sim.parts()[0].position, Some(3.into()));
    assert_eq!(read_written_rejected(&sim), (3, 3, 0));

    sim.process("b").start(import).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

/// Two parts at the same time. Each reads 4 items in chunks of 2, on its own or in a step inside of
/// it. The first item is not wanted, and the database refuses the third one.
async fn parts(p: Process, inside: bool) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let files = cx.step("files").parts(async || Ok(vec![10, 20]));
        files
            .each(2, async |part, file: i64| {
                let source = p.numbers(file..file + 4);
                let items = match inside {
                    true => part.step("load").read(source),
                    false => part.read(source),
                };
                let items = items.chunks(2).max_rejects(2).map(async |n| {
                    if n == file {
                        Err("it is not wanted")?;
                    }
                    Ok(n)
                });
                items
                    .write(async |tx, items| {
                        if items.contains(&(file + 2)) {
                            tx.fail(Cause::Data).await?;
                        }
                        insert(tx, items).await
                    })
                    .await?;
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

fn is_every_part_there_once(sim: &Sim, _: &Case) {
    let (mut rows, mut rejects) = (sim.keys("rows"), rejected(sim));
    rows.sort();
    rejects.sort();
    assert_eq!(rows, [11, 13, 21, 23]);
    assert_eq!(rejects, [10, 12, 20, 22]);
}

#[test]
fn r16_the_items_of_parts_have_their_effect_once_whatever_happens() {
    let program = async |p| parts(p, false).await;
    let explorer = Explorer::new(program, is_every_part_there_once);
    explorer.processes(2).pairs(300).run();
}

#[test]
fn r16_the_items_of_steps_in_parts_have_their_effect_once_whatever_happens() {
    let program = async |p| parts(p, true).await;
    let explorer = Explorer::new(program, is_every_part_there_once);
    explorer.pairs(300).run();
}

// ----- R17 -----

#[tokio::test(start_paused = true)]
async fn r17_items_are_written_in_the_order_they_were_read() {
    let sim = Sim::new(1);
    let (busy, most) = (Cell::new(0), Cell::new(0));
    let calls = RefCell::new(vec![]);
    let a = sim.process("a");
    let end = start(a.clone(), async |step| {
        let items = step.read(a.numbers(1..=10)).chunks(8).at_once(5);
        let items = items.map(async |n| {
            busy.set(busy.get() + 1);
            most.set(most.get().max(busy.get()));
            sleep(Duration::from_secs(20 - n as u64)).await;
            busy.set(busy.get() - 1);
            Ok(n)
        });
        items
            .write(async |tx, items| {
                calls.borrow_mut().push(items.to_vec());
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert_eq!(most.get(), 5, "so many were worked on at the same time");
    let chunks = [vec![1, 2, 3, 4, 5, 6, 7, 8], vec![9, 10]];
    assert_eq!(*calls.borrow(), chunks);
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
}

/// Every chunk but the last one is without items for another reason: 1 to 3 are left out, 4 to 6
/// fail in their function, 7 to 9 are refused by the database, and 10 to 12 cannot be read. The
/// source ends with a full chunk, and after that nothing is left to write, either.
#[tokio::test(start_paused = true)]
async fn r17_the_writer_is_never_called_without_items() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=15).broken(10..=12));
        let items = items.chunks(3).max_rejects(9);
        let items = items.filter_map(async |n| match n {
            1..=3 => Ok(None),
            4..=6 => Err("not wanted")?,
            n => Ok(Some(n)),
        });
        items
            .write(async |tx, items| {
                calls.borrow_mut().push(items.to_vec());
                if items.iter().any(|n| *n < 10) {
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert!(calls.borrow().iter().all(|items| !items.is_empty()));
    assert_eq!(calls.borrow().last(), Some(&vec![13, 14, 15]));
    assert_eq!(sim.keys("rows"), [13, 14, 15]);
    assert_eq!(rejected(&sim), [4, 5, 6, 7, 8, 9, 10, 11, 12]);
    assert_eq!(read_written_rejected(&sim), (15, 3, 9));
}

#[tokio::test(start_paused = true)]
async fn r17_the_writer_is_not_called_for_an_empty_source() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records([]));
        items.write(async |_, _| panic!("there is nothing")).await
    });
    end.await.completed();
    assert!(sim.parts()[0].done);
    assert_eq!(read_written_rejected(&sim), (0, 0, 0));
}

// ----- R18 -----

/// The ways in which a commit gets no answer.
fn unanswered(lands: bool) -> [Fault; 4] {
    // 40 s are longer than the time limit for a call, so the engine has to ask more than once.
    [(3, true), (3, false), (40, true), (40, false)].map(|(secs, error)| Fault::InFlight {
        secs,
        lands,
        error,
    })
}

/// The calls of the writer when this happens at the second commit.
async fn calls_with(fault: Fault) -> Vec<Vec<i64>> {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let a = sim.process("a").on("commit", 2, fault);
    let end = start(a.clone(), async |step| {
        let items = step.read(a.numbers(1..=7)).chunks(3);
        items
            .write(async |tx, items| {
                calls.borrow_mut().push(items.to_vec());
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    calls.into_inner()
}

#[tokio::test(start_paused = true)]
async fn r18_a_chunk_that_is_there_after_all_is_not_written_again() {
    for fault in unanswered(true) {
        let calls = calls_with(fault.clone()).await;
        assert_eq!(calls, [vec![1, 2, 3], vec![4, 5, 6], vec![7]], "{fault}");
    }
}

#[tokio::test(start_paused = true)]
async fn r18_a_chunk_that_is_not_there_is_written_again() {
    for fault in unanswered(false) {
        let calls = calls_with(fault.clone()).await;
        let chunks = [vec![1, 2, 3], vec![4, 5, 6], vec![4, 5, 6], vec![7]];
        assert_eq!(calls, chunks, "{fault}");
    }
}

/// Another fault at the moment the engine asks what became of the commit. The process can come to
/// its end or not, but the next one finds everything as it has to be.
#[tokio::test(start_paused = true)]
async fn r18_a_second_fault_while_a_commit_is_looked_up_does_no_harm() {
    let only_at_a_commit = |fault: &Fault| matches!(fault, Fault::InFlight { .. });
    for first in [unanswered(true), unanswered(false)].concat() {
        for second in Fault::all() {
            if only_at_a_commit(&second) {
                continue;
            }
            let sim = Sim::new(1);
            let a = sim.process("a").on("commit", 2, first.clone());
            let a = a.on("settle", 1, second.clone());
            a.start(import).await;
            sim.process("b").start(import).await.completed();
            assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7], "{first}, {second}");
            assert_eq!(read_written_rejected(&sim), (7, 7, 0), "{first}, {second}");
        }
    }
}

// ----- R19 -----

/// The second call of the writer loses against another transaction, and the last chunk does so when
/// it is committed.
#[tokio::test(start_paused = true)]
async fn r19_the_writer_is_called_again_with_the_same_items_in_a_new_transaction() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let lost = Fault::FailBefore(Cause::Passing);
    let a = sim.process("a").on("commit", 3, lost);
    let end = start(a.clone(), async |step| {
        let items = step.read(a.numbers(1..=7)).chunks(3);
        items
            .write(async |tx, items| {
                calls.borrow_mut().push(items.to_vec());
                insert(tx, items).await?;
                if calls.borrow().len() == 2 {
                    tx.fail(Cause::Passing).await?;
                }
                Ok(())
            })
            .await
    });
    end.await.completed();
    let (first, second, third) = (vec![1, 2, 3], vec![4, 5, 6], vec![7]);
    let expected = [first, second.clone(), second, third.clone(), third];
    assert_eq!(*calls.borrow(), expected);
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(read_written_rejected(&sim), (7, 7, 0));
}

/// Each part changes the row that the other one has, so one of them has to give way.
#[tokio::test(start_paused = true)]
async fn r19_the_part_that_lost_in_a_deadlock_is_written_after_the_other() {
    let sim = Sim::new(1);
    let crossed = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let both = cx.step("both").parts(async || Ok(vec![[1, 2], [2, 1]]));
            both.each(2, async |part, order: [i64; 2]| {
                let items = part.read(records(order));
                items
                    .write(async |tx, items| {
                        for n in items {
                            tx.upsert("totals", *n, part.number()).await?;
                            sleep(Duration::from_secs(1)).await;
                        }
                        Ok(())
                    })
                    .await?;
                Ok(())
            })
            .await?;
            Ok(())
        })
        .await
    };
    sim.process("a").start(crossed).await.completed();
    assert!(sim.log().contains("a deadlock"));
    let rows = sim.rows("totals");
    assert!(rows.len() == 2 && rows.iter().all(|row| row.writes == 2));
    assert_eq!(rows[0].value, rows[1].value, "the later one wrote both");
}

/// Checks whether a start survives an outage of so many seconds, in the middle of a step and before it has any part.
async fn survives(patience: Option<u64>, outage: u64, expected: bool) {
    survives_at(("begin", 2), &[1, 2, 3], patience, outage, expected).await;
    survives_at(("split", 1), &[], patience, outage, expected).await;
}

async fn survives_at(
    (name, nth): (&'static str, usize),
    written: &[i64],
    patience: Option<u64>,
    outage: u64,
    expected: bool,
) {
    let sim = Sim::new(1);
    let a = sim.process("a").on(name, nth, Fault::Outage(outage));
    let end = a.start(async |p: Process| {
        let mut job = Job::new("job", "1");
        if let Some(secs) = patience {
            job = job.patience(Duration::from_secs(secs));
        }
        p.job(job, async |cx| {
            let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            items.write(insert).await?;
            Ok(())
        })
        .await
    });
    let end = end.await;
    if expected {
        end.completed();
    } else {
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
        assert_eq!(sim.keys("rows"), written);
        sleep(Duration::from_secs(outage)).await;
        sim.process("b").start(import).await.completed();
    }
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

#[tokio::test(start_paused = true)]
async fn r19_an_outage_is_waited_for_two_minutes() {
    survives(None, 110, true).await;
    survives(None, 130, false).await;
}

#[tokio::test(start_paused = true)]
async fn r19_the_time_for_an_outage_can_be_set() {
    survives(Some(10), 15, false).await;
    survives(Some(300), 280, true).await;
}

/// The pauses grow, and the last one could be longer than the time that is left.
#[tokio::test(start_paused = true)]
async fn r19_a_start_does_not_give_up_before_the_time_is_over() {
    survives(Some(10), 8, true).await;
    survives(Some(30), 28, true).await;
}

/// Every step around the one that fails needs the database, too. They do not wait for it one after the
/// other.
#[tokio::test(start_paused = true)]
async fn r19_a_start_that_has_lost_its_database_ends_after_two_minutes() {
    let sim = Sim::new(1);
    let work = async |p: Process| {
        let p = &p;
        p.job(Job::new("job", "1"), async |cx| {
            let years = cx.step("years").parts(async || Ok(vec![2026, 2027]));
            let year = async |part: Part<SimTx>, year: i64| {
                let months = part.step("months").parts(async || Ok(vec![1, 2]));
                let month = async |part: Part<SimTx>, month: i64| {
                    let days = p.numbers(year * month * 100 + 1..=year * month * 100 + 7);
                    part.step("days").read(days).write(insert).await?;
                    Ok(())
                };
                months.each(1, month).await?;
                Ok(())
            };
            years.each(1, year).await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a").on("commit", 1, Fault::Outage(10_000));
    let error = a.start(work).await.error();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
    let took = sim.elapsed().as_secs();
    assert!((120..150).contains(&took), "it took {took} seconds");
}

/// While the database was away, the function of a step has found out what its parts are. This took
/// longer than two minutes, and is not lost.
#[tokio::test(start_paused = true)]
async fn r19_what_took_long_to_find_is_saved_for_two_minutes_more() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let slow = async || {
                calls.set(calls.get() + 1);
                sim.outage(300);
                sleep(Duration::from_secs(200)).await;
                Ok(vec![1, 2])
            };
            let each = async |part: Part<SimTx>, n: i64| {
                part.tx(async |tx| insert(tx, &[n]).await).await?;
                Ok(())
            };
            cx.step("files").parts(slow).each(1, each).await?;
            Ok(())
        })
        .await
    };
    sim.process("a").start(work).await.completed();
    assert_eq!((calls.get(), sim.keys("rows")), (1, vec![1, 2]));
}

/// Three outages that are longer than two minutes together, with a chunk between them.
#[tokio::test(start_paused = true)]
async fn r19_the_two_minutes_count_for_each_error() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("written", 1, Fault::Outage(100));
    let a = a.on("written", 3, Fault::Outage(100));
    let a = a.on("written", 5, Fault::Outage(100));
    a.start(import).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

/// The first chunk cannot be read for 100 seconds, and the second one for 100 more.
#[tokio::test(start_paused = true)]
async fn r19_the_two_minutes_for_reading_begin_anew_after_a_chunk() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(3);
        let items = items.map(async |n| {
            let chunk = (n as u64).div_ceil(3);
            if chunk < 3 && sim.elapsed().as_secs() < 100 * chunk {
                Err(SimError::new(Cause::Passing, "no connection"))?;
            }
            Ok(n)
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

#[tokio::test(start_paused = true)]
async fn r19_the_pauses_between_two_tries_grow() {
    let sim = Sim::new(1);
    let tries = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7));
        items
            .write(async |tx, _| {
                tries.borrow_mut().push(sim.elapsed().as_secs_f64());
                tx.fail(Cause::Passing).await
            })
            .await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
    let tries = tries.into_inner();
    let ended = sim.elapsed().as_secs_f64() - tries[0];
    assert!((115.0..=125.0).contains(&ended), "{ended}");

    let pauses: Vec<f64> = tries.windows(2).map(|t| t[1] - t[0]).collect();
    let (first, last) = (pauses[0], pauses[pauses.len() - 1]);
    assert!(first < 1.0, "a deadlock is over at once: {pauses:?}");
    assert!(last > 4.0 * first, "{pauses:?}");
    assert!(pauses.len() < 100, "{pauses:?}");
}

/// A source that is hard to reach: each call of the engine to it is a point.
struct Remote(Process);

impl Source for Remote {
    type Item = i64;
    type Position = i64;
    type Reader = RemoteReader;

    async fn describe(&self) -> Result<Value> {
        self.0.point("describe").await?;
        Ok("remote".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<RemoteReader> {
        self.0.point("open source").await?;
        let reader = records(1..=7).open(after).await?;
        Ok(RemoteReader(self.0.clone(), reader))
    }
}

struct RemoteReader(Process, RecordsReader);

impl Reader for RemoteReader {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        self.0.point("next").await?;
        self.1.next().await
    }
}

/// The same for another list of numbers.
struct Listed(Process, Records);

impl Source for Listed {
    type Item = i64;
    type Position = i64;
    type Reader = RemoteReader;

    async fn describe(&self) -> Result<Value> {
        self.1.describe().await
    }

    async fn open(&self, after: Option<i64>) -> Result<RemoteReader> {
        Ok(RemoteReader(self.0.clone(), self.1.open(after).await?))
    }
}

/// The error comes before anything is read, or in the second chunk: when 4 or 5 is read, or from the
/// function of one of them. What was read before it is not worked on again.
#[tokio::test(start_paused = true)]
async fn r19_after_a_passing_error_reading_begins_again_after_the_last_item_that_is_done() {
    let cases = [
        ("describe", 1, vec![1, 2, 3, 4, 5, 6, 7]),
        ("open source", 1, vec![1, 2, 3, 4, 5, 6, 7]),
        ("next", 4, vec![1, 2, 3, 4, 5, 6, 7]),
        ("next", 5, vec![1, 2, 3, 4, 5, 6, 7]),
        ("work", 4, vec![1, 2, 3, 4, 4, 5, 6, 7]),
        ("work", 5, vec![1, 2, 3, 4, 5, 5, 6, 7]),
    ];
    for (point, nth, expected) in cases {
        let sim = Sim::new(1);
        let worked_on = RefCell::new(vec![]);
        let lost = Fault::FailBefore(Cause::Passing);
        let a = sim.process("a").on(point, nth, lost);
        let end = start(a.clone(), async |step| {
            let items = step.read(Remote(a.clone())).chunks(3).max_rejects(7);
            let items = items.map(async |n| {
                worked_on.borrow_mut().push(n);
                a.point("work").await?;
                Ok(n)
            });
            items.write(insert).await
        });
        end.await.completed();
        assert_eq!(*worked_on.borrow(), expected, "{point}");
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(read_written_rejected(&sim), (7, 7, 0));
    }
}

/// The end was read already, and then the function of the last item fails. When reading begins again,
/// there are more items.
#[tokio::test(start_paused = true)]
async fn r19_a_source_that_has_grown_meanwhile_is_read_to_its_end() {
    let sim = Sim::new(1);
    let last = AtomicI64::new(3);
    start(sim.process("a"), async |step| {
        let fetch = async |after: Option<i64>| {
            let all = after.unwrap_or(0) + 1..=last.load(Relaxed);
            Ok(all.collect::<Vec<_>>())
        };
        let items = step.read(pages("id", fetch, |n| *n)).chunks(10);
        let items = items.map(async |n| match n == 3 && last.swap(5, Relaxed) == 3 {
            true => Err(passing("the service is busy")),
            false => Ok(n),
        });
        items.write(async |tx, items| insert(tx, items).await).await
    })
    .await
    .completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5]);
}

/// More than two minutes are between any two of its failures, and two of them are in the first chunk.
#[tokio::test(start_paused = true)]
async fn r19_a_source_that_fails_before_any_chunk_is_full_comes_to_its_end() {
    let sim = Sim::new(1);
    let a = [3, 6, 9].into_iter().fold(sim.process("a"), |a, nth| {
        a.on("next", nth, Fault::FailBefore(Cause::Passing))
    });
    let end = start(a.clone(), async |step| {
        let items = step.read(Remote(a.clone())).chunks(5);
        let items = items.map(async |n| {
            sleep(Duration::from_secs(70)).await;
            Ok(n)
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(read_written_rejected(&sim), (7, 7, 0));
    assert!(sim.elapsed() < Duration::from_secs(7 * 70 + 1));
}

/// Two deadlocks for 5, and more than two minutes between them in which the engine comes closer to it.
#[tokio::test(start_paused = true)]
async fn r19_the_two_minutes_begin_anew_while_a_bad_item_is_looked_for() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records([5, 6, 7, 8])).max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            sleep(Duration::from_secs(25)).await;
            tx.get("rows", 0).await?;
            sleep(Duration::from_secs(25)).await;
            calls.borrow_mut().push(items.to_vec());
            let deadlocks = [1, 5].contains(&calls.borrow().len());
            if deadlocks {
                tx.fail(Cause::Passing).await?;
            }
            if items.contains(&5) {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    let first: Vec<_> = calls.take().into_iter().take(6).collect();
    let [all, two, one] = [vec![5, 6, 7, 8], vec![5, 6], vec![5]];
    let expected = [all.clone(), all, two, one.clone(), one.clone(), one];
    assert_eq!(
        first, expected,
        "the second deadlock is 200 s after the first"
    );
    assert_eq!(sim.keys("rows"), [6, 7, 8]);
    assert_eq!(rejected(&sim), [5]);
}

/// The first items of the chunk can be read each time. This must not begin the two minutes anew.
#[tokio::test(start_paused = true)]
async fn r19_a_function_that_always_fails_is_tried_for_two_minutes() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).max_rejects(7);
        let items = items.map(async |n| match n {
            6 => Err(SimError::new(Cause::Passing, "no connection"))?,
            n => Ok(n),
        });
        items.write(insert).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
    let ended = sim.elapsed().as_secs();
    assert!((115..=125).contains(&ended), "{ended}");
    assert!(sim.rejects().is_empty());
}

/// The places where a chunk can fail, and what kind of error this is.
const PLACES: [(&str, ErrorKind); 4] = [
    ("page", ErrorKind::Function),
    ("begin", ErrorKind::Database),
    ("written", ErrorKind::Function),
    ("commit", ErrorKind::Database),
];

#[tokio::test(start_paused = true)]
async fn r19_any_other_error_ends_the_step_at_once() {
    for (point, _) in PLACES {
        let sim = Sim::new(1);
        let failed = Fault::FailBefore(Cause::Other);
        let a = sim.process("a").on(point, 2, failed);
        let error = a.start(import).await.error();
        let text = format!("{error:?}");
        assert!(text.contains("load"), "{text}");
        assert!(text.contains("the call failed"), "{text}");
        let calls = a.points().iter().filter(|p| p.name == "written").count();
        assert!(calls <= 2, "{point} was tried again");
        assert!(sim.elapsed() < Duration::from_secs(1));
        // The first page has the items 1 to 4, and the last one of them waits for the second page (R27).
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
        assert_eq!(read_written_rejected(&sim), (3, 3, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn r19_an_error_says_whether_the_database_or_a_function_failed() {
    for (point, kind) in PLACES {
        let failed = Fault::FailBefore(Cause::Other);
        let a = Sim::new(1).process("a").on(point, 2, failed);
        let error = a.start(import).await.error();
        assert_eq!(error.kind(), kind, "{point}: {error:?}");
    }
}

/// The same for an error that does not pass in two minutes. The shop is not the database.
#[tokio::test(start_paused = true)]
async fn r31_an_error_says_who_stayed_away() {
    for (point, _) in PLACES {
        let away = Fault::Outage(1000);
        let a = Sim::new(1).process("a").on(point, 2, away);
        let error = a.start(import).await.error();
        assert_eq!(error.kind(), ErrorKind::Unavailable, "{point}: {error:?}");
        assert_eq!(error.exit_code(), 75, "it is enough to start again later");
    }
    let end = start(Sim::new(1).process("a"), async |step| {
        let orders = step.read(records(1..=7));
        orders
            .write(async |_, _| Err(passing("the shop is closed")))
            .await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
    assert_eq!(error.exit_code(), 1);
}

/// An error type of the job itself. What happened is in its `source`.
#[derive(Debug)]
struct ShopError(BoxError);

impl fmt::Display for ShopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the shop cannot take this order")
    }
}

impl StdError for ShopError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.0)
    }
}

/// A deadlock in the first call of the writer. In the first one for 5 a lost connection, and in the
/// second one what the job has marked itself.
#[tokio::test(start_paused = true)]
async fn r19_a_passing_error_is_found_inside_of_an_error_of_the_job() {
    let sim = Sim::new(1);
    let (writes, works) = (Cell::new(0), Cell::new(0));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(3).max_rejects(7);
        let items = items.map(async |n| {
            works.set(works.get() + usize::from(n == 5));
            match works.get() {
                1 if n == 5 => {
                    let lost = SimError::new(Cause::Passing, "no connection");
                    Err(ShopError(lost.into()))?
                }
                2 if n == 5 => Err(ShopError(passing("the shop is closed")))?,
                _ => Ok(n),
            }
        });
        items
            .write(async |tx, items| {
                writes.set(writes.get() + 1);
                if writes.get() == 1 {
                    tx.fail(Cause::Passing).await.map_err(ShopError)?;
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert!(sim.rejects().is_empty());
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!((writes.get(), works.get()), (4, 3));
}

/// A service of the job is being started anew. The first error says itself that it passes. The
/// other one is a refused connection, which passes whatever it goes to.
#[tokio::test(start_paused = true)]
async fn r19_a_service_that_is_away_is_tried_again() {
    let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
    for says_so in [true, false] {
        let away = || match says_so {
            true => passing("the service is busy"),
            false => ShopError(refused().into()).into(),
        };
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).chunks(3).max_rejects(7);
            let items = items.map(async |n| {
                calls.set(calls.get() + 1);
                if calls.get() < 4 { Err(away()) } else { Ok(n) }
            });
            items.write(insert).await
        });
        end.await.completed();
        assert_eq!((calls.get(), sim.keys("rows").len()), (10, 7));
        assert!(sim.rejects().is_empty());

        // If it stays away, a function of the job has failed, and not the database.
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).max_rejects(7);
            let items = items.map(async |_| Err::<i64, _>(away()));
            items.write(insert).await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        let ended = sim.elapsed().as_secs();
        assert!((115..=125).contains(&ended), "{ended}");
        assert!(sim.rejects().is_empty());
    }
}

/// An error of an HTTP client, which has a type of its own.
#[derive(Debug)]
struct Said(&'static str);

impl fmt::Display for Said {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl StdError for Said {}

/// What a function can get instead of an answer. No item is to blame for that, so it is made once more. The others are answers, or
/// the job wants the item to be set aside and leaves nothing but a text.
#[tokio::test(start_paused = true)]
async fn r19_a_call_without_an_answer_is_made_again_whoever_says_so() {
    let elapsed = async || {
        let late = timeout(Duration::from_millis(1), pending::<()>()).await;
        late.expect_err("it never ends")
    };
    let elapsed = [elapsed().await, elapsed().await];
    let nowhere = || ("no-such-host.invalid", 80).to_socket_addrs().map(drop);
    let kinds = [
        io::ErrorKind::HostUnreachable,
        // Whoever makes a connection for each item can use up the ports of his computer. They are free again after a while.
        io::ErrorKind::AddrNotAvailable,
        io::ErrorKind::NetworkUnreachable,
        io::ErrorKind::NetworkDown,
        io::ErrorKind::TimedOut,
        io::ErrorKind::ConnectionReset,
    ];
    let mut errors: Vec<(bool, BoxError)> = vec![
        (true, nowhere().expect_err("there is such a host").into()),
        (
            true,
            Said("connection closed before message completed").into(),
        ),
        (true, Said("operation timed out").into()),
        (false, Said("status 404").into()),
        (false, "the amount is no number".into()),
        (false, "operation timed out".into()),
        (false, io::Error::from(io::ErrorKind::NotFound).into()),
    ];
    errors.extend(elapsed.map(|e| (true, e.into())));
    errors.extend(kinds.map(|kind| (true, io::Error::from(kind).into())));
    for (passes, error) in errors {
        let text = format!("{error:?}");
        let sim = Sim::new(1);
        let error = RefCell::new(Some(ShopError(error)));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(1);
            let items = items.map(async |n| match error.borrow_mut().take_if(|_| n == 2) {
                Some(error) => Err(error)?,
                None => Ok(n),
            });
            items.write(insert).await
        });
        end.await.completed();
        let expected = if passes { vec![] } else { vec![2] };
        assert_eq!(rejected(&sim), expected, "{text}");
    }
}

// ----- R20 -----

#[tokio::test(start_paused = true)]
async fn r20_a_writer_that_ends_the_transaction_is_refused() {
    for commits in [true, false] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).chunks(3);
            items
                .write(async |tx, items| {
                    calls.set(calls.get() + 1);
                    insert(tx, items).await?;
                    match commits {
                        true => tx.commit().await,
                        false => tx.rollback().await,
                    }
                })
                .await
        });
        let error = end.await.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
        assert!(text.contains("transaction"), "{text}");
        assert_eq!(calls.get(), 1);
        assert_eq!(sim.parts()[0].position, None);
        assert_eq!(read_written_rejected(&sim), (0, 0, 0));
        // The engine cannot take back what the writer has committed.
        let rows: &[i64] = if commits { &[1, 2, 3] } else { &[] };
        assert_eq!(sim.keys("rows"), rows);
    }
}

/// It goes on for longer than it would with a transaction that is gone. If it was called again, its rows would be
/// written twice.
#[tokio::test(start_paused = true)]
async fn r20_a_function_that_ends_its_transaction_is_not_called_again() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |cx: Cx<SimTx>| {
        let work = async |tx: &mut SimTx| {
            calls.set(calls.get() + 1);
            tx.commit().await?;
            sleep(Duration::from_secs(60)).await;
            Ok(())
        };
        Ok(cx.step("step").tx(work).await?)
    };
    let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert_eq!(calls.get(), 1);
}

/// The database refuses 3. To find it the engine calls the writer with fewer items, and this time
/// they all fit, so the writer comes to its commit.
/// What it has written is there, whatever its error says about trying again or about the data.
#[tokio::test(start_paused = true)]
async fn r20_a_function_that_ends_its_transaction_and_fails_is_not_called_again() {
    for cause in [Cause::Passing, Cause::Data, Cause::Other] {
        for is_writer in [true, false] {
            let sim = Sim::new(1);
            let calls = Cell::new(0);
            let work = async |tx: &mut SimTx, items: &[i64]| {
                calls.set(calls.get() + 1);
                insert(tx, items).await?;
                tx.commit().await?;
                Err(SimError::new(cause, "no more today").into())
            };
            let end = start(sim.process("a"), async |step| match is_writer {
                true => {
                    let items = step.read(records(1..=7)).chunks(3).max_rejects(7);
                    items.write(work).await
                }
                false => {
                    let done = step.tx(async |tx| work(tx, &[1, 2, 3]).await).await;
                    done.map(|()| Counts::default())
                }
            });
            let error = end.await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
            assert!(text.contains("ended the transaction"), "{text}");
            assert!(text.contains("no more today"), "{text}");
            assert_eq!(calls.get(), 1, "{text}");
            assert_eq!(sim.keys("rows"), [1, 2, 3]);
            assert!(sim.rejects().is_empty());
        }
    }
}

/// The step of such a function is inside of another one, and that fails with a passing error. When it is called again, it
/// comes to the step once more, and what the function has written would be there twice.
#[tokio::test(start_paused = true)]
async fn r20_nor_does_a_function_around_its_step_get_it_called_again() {
    type Make = fn(Error) -> BoxError;
    let made: [(_, _, Make); 4] = [
        ("as it is", true, |e| e.into()),
        ("marked", true, |e| passing(e)),
        ("in an error of the job", false, |e| Behind(e).into()),
        ("a new one", false, |e| passing(e.to_string())),
    ];
    for around in ["map", "write", "run", "tx", "send", "parts"] {
        for (what, is_known, make) in made {
            let sim = Sim::new(1);
            let calls = Cell::new(0);
            let work = async |cx: Cx<SimTx>| {
                let inner = async || {
                    let work = async |tx: &mut SimTx| {
                        calls.set(calls.get() + 1);
                        tx.insert("rows", calls.get(), "").await?;
                        tx.commit().await?;
                        Err(passing("busy"))
                    };
                    let done: Result<(), _> = cx.step("inner").before("outer").tx(work).await;
                    done.map_err(make)
                };
                let outer = cx.step("outer");
                let items = async || Ok(vec![1]);
                match around {
                    "map" => {
                        let items = outer.read(records(1..=1)).map(async |_| inner().await);
                        items.write(async |_: &mut SimTx, _: &[()]| Ok(())).await?;
                    }
                    "write" => {
                        let items = outer.read(records(1..=1));
                        items.write(async |_: &mut SimTx, _| inner().await).await?;
                    }
                    "run" => outer.run(async |_| inner().await).await?,
                    "tx" => outer.tx(async |_| inner().await).await?,
                    "send" => {
                        let items = outer.read(records(1..=1));
                        let send = async |_: &[i64], _| inner().await;
                        items.send(Doubt::Resend, send).await?;
                    }
                    _ => {
                        let split = async || {
                            inner().await?;
                            items().await
                        };
                        outer.parts(split).each(1, async |_, _: i64| Ok(())).await?;
                    }
                }
                Ok(())
            };
            let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
            let error = sim.process("a").start(program).await.error();
            let text = format!("{around}, {what}: {error:?}");
            assert_eq!(calls.get(), 1, "{text}");
            assert!(text.contains("the function has ended"), "{text}");
            assert_eq!(sim.keys("rows"), [1], "{text}");
            // The engine still sees what it is about, and does not try for two minutes what cannot work.
            assert!(
                !is_known || sim.elapsed() < Duration::from_secs(1),
                "{text}"
            );
        }
    }
}

/// An error of the job that only shows what is behind the one in it, like `#[error(transparent)]` of `thiserror`.
#[derive(Debug)]
struct Behind(Error);

impl fmt::Display for Behind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl StdError for Behind {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source()
    }
}

/// The job comes to the step once more by itself, for whatever reason. What the function has written would be there twice.
#[tokio::test(start_paused = true)]
async fn r20_nor_does_the_job_get_it_called_again() {
    for how in ["a loop", "another item", "fewer items", "parts"] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let work = async |cx: Cx<SimTx>| {
            let own = async |tx: &mut SimTx| {
                calls.set(calls.get() + 1);
                tx.insert("rows", calls.get(), "").await?;
                tx.commit().await
            };
            let inner = async || cx.step("inner").before("outer").tx(own).await;
            let outer = cx.step("outer").read(records(1..=4)).max_rejects(4);
            match how {
                "a loop" => {
                    for _ in 0..3 {
                        let _ = inner().await;
                    }
                }
                // Each of them is set aside for a text that does not say what it is about.
                "another item" => {
                    let items =
                        outer.map(async |_| inner().await.map_err(|e| e.to_string().into()));
                    items.write(async |_: &mut SimTx, _: &[()]| Ok(())).await?;
                }
                "fewer items" => {
                    let write = async |_: &mut SimTx, items: &[i64]| {
                        let _ = inner().await;
                        match items.contains(&3) {
                            true => Err(SimError::new(Cause::Data, "3 is bad").into()),
                            false => Ok(()),
                        }
                    };
                    outer.write(write).await?;
                }
                _ => {
                    for _ in 0..3 {
                        let parts = cx.step("split").parts(async || Ok(vec![1, 2, 3]));
                        let _ = parts.each(1, async |part, _| Ok(part.tx(own).await?)).await;
                    }
                }
            }
            Ok(())
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        let error = sim.process("a").start(program).await.error();
        let expected: &[i64] = if how == "parts" { &[1, 2, 3] } else { &[1] };
        assert_eq!(sim.keys("rows"), expected, "{how}: {error:?}");
        assert!(!sim.completed(), "{how}");
    }
}

/// The function of a part returns before the work on it is over: a task of its own goes on with that, or the job does so
/// later. The transaction there begins late: the job has come to the step once more meanwhile, and this start knows what
/// the function does.
#[tokio::test(start_paused = true)]
async fn r20_nor_does_what_was_left_behind_call_it_again() {
    for is_task in [true, false] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("begin", 1, Fault::Late(20));
        let calls = Rc::new(Cell::new(0));
        let work = async |cx: Cx<SimTx>| {
            let left_behind = RefCell::new(None);
            for is_first in [true, false] {
                let each = async |part: Part<SimTx>, _: i64| {
                    let calls = Rc::clone(&calls);
                    let mut own = Box::pin(async move {
                        let own = async |tx: &mut SimTx| {
                            calls.set(calls.get() + 1);
                            tx.insert("rows", calls.get(), "").await?;
                            tx.commit().await?;
                            Err::<(), _>(passing("busy"))
                        };
                        part.tx(own).await
                    });
                    let time = Duration::from_secs(5);
                    match (is_first, is_task) {
                        (false, _) => own.await?,
                        (true, true) => timeout(time, spawn_local(own)).await???,
                        (true, false) => {
                            let done = timeout(time, &mut own).await;
                            *left_behind.borrow_mut() = Some(own);
                            done??;
                        }
                    }
                    Ok(())
                };
                let parts = cx.step("step").parts(async || Ok(vec![1]));
                parts.each(1, each).await.unwrap_err();
            }
            sleep(Duration::from_secs(60)).await;
            if let Some(own) = left_behind.take() {
                own.await.unwrap_err();
            }
            Ok(())
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        let end = LocalSet::new().run_until(a.start(program)).await;
        let text = format!("{is_task}: {:?}\n{}", end.error(), sim.log());
        assert_eq!(sim.keys("rows"), [1], "{text}");
        assert_eq!(calls.get(), 1, "{text}");
    }
}

/// The job has given up on a task that still waits for the answer about its transaction, and comes to the step once more.
/// That waits for the answer as well.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_called_again_before_the_answer() {
    for (question, fails) in [("check", true), ("commit", false)] {
        let sim = Sim::new(1);
        let a = sim.process("a").on(question, 1, Fault::Late(20));
        let calls = Rc::new(Cell::new(0));
        let work = async |cx: Cx<SimTx>| {
            for is_first in [true, false] {
                let each = async |part: Part<SimTx>, _: i64| {
                    let calls = Rc::clone(&calls);
                    let own = async move {
                        let own = async |tx: &mut SimTx| {
                            calls.set(calls.get() + 1);
                            tx.insert("rows", calls.get(), "").await?;
                            tx.commit().await?;
                            match fails {
                                true => Err(passing("busy")),
                                false => Ok(()),
                            }
                        };
                        part.tx(own).await
                    };
                    match is_first {
                        true => timeout(Duration::from_secs(1), spawn_local(own)).await??,
                        false => own.await,
                    }?;
                    Ok(())
                };
                let parts = cx.step("step").parts(async || Ok(vec![1]));
                parts.each(1, each).await.unwrap_err();
            }
            Ok(())
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        LocalSet::new().run_until(a.start(program)).await.error();
        assert_eq!(sim.keys("rows"), [1], "{}", sim.log());
    }
}

/// On several threads a function that keeps its thread busy goes on when the job has given up on its task. The job comes to
/// the step once more before the function has returned.
#[tokio::test(flavor = "multi_thread")]
async fn r20_nor_is_it_called_again_while_it_keeps_its_thread_busy() {
    static COMMITTED: Notify = Notify::const_new();
    async fn own(tx: &mut SimTx) -> Result<()> {
        tx.commit().await?;
        COMMITTED.notify_one();
        block_in_place(|| std::thread::sleep(Duration::from_millis(400)));
        Err(passing("busy"))
    }
    let calls = AtomicI64::new(0);
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                calls.fetch_add(1, Relaxed);
                let own = tokio::spawn(async move { part.tx(own).await });
                if is_first {
                    COMMITTED.notified().await;
                    return Err("no more patience".into());
                }
                Ok(own.await??)
            };
            let parts = cx.step("step").parts(async || Ok(vec![1]));
            parts.each(1, each).await.unwrap_err();
        }
        Ok(())
    };
    let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
    sim.process("a").start(program).await.error();
    assert_eq!(calls.into_inner(), 1, "{}", sim.log());
}

/// If the job has put the work aside instead, nobody ever hears of the answer.
#[tokio::test(start_paused = true)]
async fn r20_a_question_that_was_put_aside_only_counts_for_as_long_as_the_lease() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("check", 1, Fault::Late(20));
    let aside = RefCell::new(None);
    let work = async |cx: Cx<SimTx>| {
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                let own = async move |tx: &mut SimTx| {
                    tx.insert("rows", i64::from(is_first), "").await?;
                    if is_first {
                        Err(passing("busy"))
                    } else {
                        Ok(())
                    }
                };
                let mut own = Box::pin(async move { part.tx(own).await });
                let answer = timeout(Duration::from_secs(1), &mut own).await;
                aside.replace(Some(own));
                Ok(answer??)
            };
            let parts = cx.step("step").parts(async || Ok(vec![1]));
            let _ = parts.each(1, each).await;
        }
        Ok(())
    };
    let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
    a.start(program).await.completed();
    assert_eq!(sim.keys("rows"), [0], "{}", sim.log());
}

/// Work on a part that the job has put aside.
type Aside = Pin<Box<dyn Future<Output = Result<Counts, Error>>>>;

/// The job comes back to the question while the part is worked on once more. From then on it is known what the function does,
/// so it is not called for the next chunk.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_called_again_after_an_answer_that_was_late() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("check", 1, Fault::Late(20));
    let calls = Rc::new(Cell::new(0));
    let aside = Rc::new(RefCell::new(None::<Aside>));
    let work = async |cx: Cx<SimTx>| {
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                let (calls, late) = (Rc::clone(&calls), Rc::clone(&aside));
                let write = async move |tx: &mut SimTx, _: &[i64]| {
                    calls.set(calls.get() + 1);
                    if is_first {
                        tx.commit().await?;
                        return Err(passing("busy"));
                    }
                    let late = late.take();
                    if let Some(late) = late {
                        late.await.unwrap_err();
                    }
                    Ok(())
                };
                let items = part.read(records(1..=3)).chunks(1);
                let mut own = Box::pin(items.write(write));
                let answer = timeout(Duration::from_secs(1), &mut own).await;
                if is_first {
                    aside.replace(Some(own));
                }
                answer??;
                Ok(())
            };
            let parts = cx.step("step").parts(async || Ok(vec![1]));
            parts.each(1, each).await.unwrap_err();
        }
        Ok(())
    };
    let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
    let error = a.start(program).await.error();
    assert_eq!(calls.get(), 2, "{error:?}\n{}", sim.log());
}

/// The answer is there, and the job comes back to the question at any moment of the second try, also when Tokio lets others
/// go first just then. From that moment on the function is not called.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_called_again_from_the_moment_of_the_answer() {
    let budget = budget::all().await;
    // For the last poll before that moment, only some of it is left.
    let moments = (0..12).flat_map(|left| (1..30).map(move |moment| (left, moment)));
    for (question, fails) in [("check", true), ("commit", false)] {
        let mut seen = BTreeSet::new();
        for (left, moment) in moments.clone() {
            let sim = Sim::new(1);
            let a = sim.process("a").on(question, 1, Fault::Late(20));
            let calls = Rc::new(Cell::new(0));
            let aside = RefCell::new(None::<Aside>);
            let before = Cell::new(None);
            let each = async |part: Part<SimTx>, _: i64| {
                let (count, late) = (Rc::clone(&calls), aside.take());
                let is_first = late.is_none();
                let write = async move |tx: &mut SimTx, _: &[i64]| {
                    count.set(count.get() + 1);
                    if is_first {
                        tx.commit().await?;
                    }
                    if is_first && fails {
                        return Err(passing("busy"));
                    }
                    Ok(())
                };
                let mut own = Box::pin(part.read(records(1..=3)).chunks(1).write(write));
                let Some(mut late) = late else {
                    let answer = timeout(Duration::from_secs(1), &mut own).await;
                    aside.replace(Some(own));
                    answer??;
                    return Ok(());
                };
                let mut polls = 0;
                let both = poll_fn(|cx| {
                    polls += 1;
                    if polls == moment {
                        (left..budget).for_each(|_| budget::use_up(cx));
                    }
                    if polls == moment + 1 {
                        before.set(Some(calls.get()));
                        let _ = late.as_mut().poll(cx);
                    }
                    own.as_mut().poll(cx)
                });
                both.await?;
                Ok(())
            };
            let work = async |cx: Cx<SimTx>| {
                for _ in 0..2 {
                    let parts = cx.step("step").parts(async || Ok(vec![1]));
                    let _ = parts.each(1, &each).await;
                }
                Ok(())
            };
            let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
            let end = a.start(program).await;
            if let Some(before) = before.get() {
                let text = format!("{question}, {left}, {moment}: {end:?}\n{}", sim.log());
                assert_eq!(calls.get(), before, "{text}");
                seen.insert(before);
            }
        }
        assert_eq!(Vec::from_iter(seen), [1, 2, 3, 4], "{question}");
    }
}

/// When `a` hears what became of its transaction, the part belongs to `b`. But `b` dies, and `a` gets it back.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_called_again_with_a_part_that_was_lost_in_between() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("written", 1, Fault::FreezeBefore(50));
    let a = a.on("beat", 2, Fault::HangBefore);
    let b = sim.process("b").on("begun", 1, Fault::DieBefore);
    let program = async |p: Process| {
        let calls = Cell::new(0);
        let work = async |tx: &mut SimTx| {
            p.point("begun").await?;
            calls.set(calls.get() + 1);
            tx.insert("rows", calls.get(), "").await?;
            tx.commit().await?;
            p.point("written").await
        };
        let step = async |step: Step<SimTx>| step.tx(work).await.map(|()| Counts::default());
        one_step(&p, step).await
    };
    let later = async {
        sleep(Duration::from_secs(1)).await;
        assert!(b.start(program).await.died());
    };
    let (end, ()) = tokio::join!(a.start(program), later);
    let error = end.error();
    let text = format!("{error:?}\n{}", sim.log());
    assert_eq!(sim.keys("rows"), [1], "{text}");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
    assert!(sim.elapsed() > Duration::from_secs(60), "{text}");
}

/// The database does not say what became of the transaction. If that is because the connection is lost, nobody can find
/// out, and the function is called again. Any other error ends the step like everywhere else, and the job cannot get the
/// function called again either.
#[tokio::test(start_paused = true)]
async fn r20_a_function_is_only_called_again_without_an_answer_if_the_connection_is_lost() {
    for (cause, again) in [(Cause::Passing, true), (Cause::Other, false)] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("check", 1, Fault::FailBefore(cause));
        let calls = Cell::new(0);
        let work = async |tx: &mut SimTx| {
            calls.set(calls.get() + 1);
            if calls.get() > 1 {
                return Ok(());
            }
            tx.insert("rows", 1, "").await?;
            tx.commit().await?;
            Err(passing("busy"))
        };
        let errors = RefCell::new(vec![]);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                for _ in 0..2 {
                    match cx.step("step").tx(work).await {
                        Ok(()) => return Ok(()),
                        Err(e) => errors.borrow_mut().push((e.kind(), format!("{e:?}"))),
                    }
                }
                Err("twice".into())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = a.start(program).await;
        let errors = errors.into_inner();
        if again {
            end.completed();
            assert_eq!((calls.get(), errors), (2, vec![]));
            continue;
        }
        assert_eq!(calls.get(), 1, "{errors:?}");
        let kinds: Vec<_> = errors.iter().map(|(kind, _)| *kind).collect();
        assert_eq!(kinds, [ErrorKind::Database, ErrorKind::Misuse]);
        for (_, text) in errors {
            assert!(text.contains("the call failed"), "{text}");
            assert!(text.contains("busy"), "{text}");
        }
    }
}

/// The engine puts the error of the function into words, and the code of the job panics there. Nothing else ends because of that (R31), and
/// the job comes to the step once more.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_if_there_are_no_words_for_its_error() {
    #[derive(Debug)]
    struct NoWords;
    impl fmt::Display for NoWords {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("there are no words for this")
        }
    }
    impl StdError for NoWords {}

    for refused in [false, true] {
        let sim = Sim::new(1);
        let mut a = sim.process("a");
        if refused {
            a = a.on("check", 1, Fault::FailBefore(Cause::Other));
        }
        let calls = Rc::new(Cell::new(0));
        let ends = RefCell::new(vec![]);
        let work = async |cx: Cx<SimTx>| {
            for _ in 0..2 {
                let (step, calls) = (cx.step("step"), Rc::clone(&calls));
                let own = async move |tx: &mut SimTx| {
                    calls.set(calls.get() + 1);
                    tx.insert("rows", calls.get(), "").await?;
                    tx.commit().await?;
                    Result::<()>::Err(passing(NoWords))
                };
                let end = spawn_local(async move { step.tx(own).await }).await;
                ends.borrow_mut().push(end);
            }
            Ok(())
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        let error = LocalSet::new().run_until(a.start(program)).await.error();
        let text = format!("refused: {refused}, {error:?}\n{}", sim.log());
        assert_eq!(sim.keys("rows"), [1], "{text}");
        let ends = ends.take().into_iter();
        let ends = ends.map(|end| end.expect("no panic").expect_err("it has failed"));
        let [first, second] = <[_; 2]>::try_from(Vec::from_iter(ends)).expect("two calls");
        let (kind, why) = match refused {
            true => (ErrorKind::Database, "cannot check a transaction"),
            false => (ErrorKind::Misuse, "the function has ended the transaction"),
        };
        assert_eq!((first.kind(), second.kind()), (kind, ErrorKind::Misuse));
        assert!(
            format!("{second:?}").contains("does not call its function again"),
            "{second:?}"
        );
        for error in [first, second] {
            let error = format!("{error:?}");
            let hidden = "it cannot be shown, because the function for it has panicked";
            assert!(error.contains(why) && error.contains(hidden), "{error}");
        }
    }
}

/// The heart of `a` stands still for a while. So its lease is over, and it hears that the part belongs to `b` while it still
/// waits for the answer about the transaction. Then `b` dies, and `a` gets the part back.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_if_the_part_gets_lost_while_the_engine_asks() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("check", 1, Fault::Late(20));
    let a = a.on("beat", 2, Fault::HangBefore);
    let a = a.on("beat", 3, Fault::HangBefore);
    let b = sim.process("b").on("begun", 1, Fault::DieBefore);
    let program = async |p: Process| {
        let calls = Cell::new(0);
        let work = async |tx: &mut SimTx| {
            p.point("begun").await?;
            sleep(Duration::from_secs(20)).await;
            calls.set(calls.get() + 1);
            tx.insert("rows", calls.get(), "").await?;
            tx.commit().await?;
            Err(passing("busy"))
        };
        let step = async |step: Step<SimTx>| step.tx(work).await.map(|()| Counts::default());
        one_step(&p, step).await
    };
    let later = async {
        sleep(Duration::from_secs(1)).await;
        assert!(b.start(program).await.died());
    };
    let (end, ()) = tokio::join!(a.start(program), later);
    let text = format!("{:?}\n{}", end.error(), sim.log());
    assert_eq!(sim.keys("rows"), [1], "{text}");
}

/// The same while the engine goes back to a savepoint, because the function has ended its transaction when a bad item was looked for.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_if_the_part_gets_lost_while_the_engine_goes_back() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("back_to_savepoint", 1, Fault::Late(20));
    let a = a.on("beat", 2, Fault::HangBefore);
    let a = a.on("beat", 3, Fault::HangBefore);
    let b = sim.process("b").on("begun", 1, Fault::DieBefore);
    let program = async |p: Process| {
        let calls = Cell::new(0);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            p.point("begun").await?;
            if items.len() == 4 {
                tx.fail(Cause::Data).await?;
            }
            sleep(Duration::from_secs(20)).await;
            calls.set(calls.get() + 1);
            tx.insert("rows", calls.get(), "").await?;
            tx.commit().await?;
            Err(bad("one of them is bad"))
        };
        let step = async |step: Step<SimTx>| {
            let items = step.read(records(1..=4)).max_rejects(4);
            items.write(write).await
        };
        one_step(&p, step).await
    };
    let later = async {
        sleep(Duration::from_secs(1)).await;
        assert!(b.start(program).await.died());
    };
    let (end, ()) = tokio::join!(a.start(program), later);
    let text = format!("{:?}\n{}", end.error(), sim.log());
    assert_eq!(sim.keys("rows"), [1], "{text}");
}

/// What cuts a step off that takes too long.
#[derive(Debug, Clone, Copy, PartialEq)]
enum CutBy {
    Nothing,
    Stalled,
    Job,
}

impl CutBy {
    const AFTER: Duration = Duration::from_secs(5);

    fn job(self) -> Job {
        match self {
            CutBy::Stalled => Job::new("job", "1").stall_limit(Self::AFTER),
            _ => Job::new("job", "1"),
        }
    }

    async fn wait_for(self, step: impl Future) {
        match self {
            CutBy::Job => drop(timeout(Self::AFTER, step).await),
            _ => drop(step.await),
        }
    }
}

/// The engine knows by then what the function has done, and still waits for the end of the rollback.
#[tokio::test(start_paused = true)]
async fn r20_nor_is_it_if_the_step_is_cut_off_after_the_answer() {
    for cut_by in [CutBy::Stalled, CutBy::Job] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("rollback", 1, Fault::Late(20));
        let calls = Cell::new(0);
        let work = async |tx: &mut SimTx| {
            calls.set(calls.get() + 1);
            tx.insert("rows", calls.get(), "").await?;
            tx.commit().await?;
            Result::<()>::Err(passing("busy"))
        };
        let work = async |cx: Cx<SimTx>| {
            for _ in 0..2 {
                cut_by.wait_for(cx.step("own").tx(work)).await;
            }
            Ok(())
        };
        let end = a.start(async |p| p.job(cut_by.job(), work).await).await;
        let text = format!("cut by {cut_by:?}: {:?}\n{}", end.error(), sim.log());
        assert_eq!(sim.keys("rows"), [1], "{text}");
    }
}

/// A function that commits the transaction itself, and looks whether it may be called.
struct Committing {
    /// Whether it is called in a task of its own. There nobody cuts off the question about its transaction.
    in_a_task: bool,
    /// When it did so the last time, and how many points there were.
    ended: Cell<Option<(Instant, usize)>>,
    /// Kept for the end, because nobody hears of a panic in a task.
    wrong: Rc<Cell<Option<String>>>,
}

impl Committing {
    async fn call(&self, p: &Process, tx: &mut SimTx, returns: Option<Cause>) -> Result<()> {
        let is_answered = |question: &Point| match &question.fault {
            Some(Fault::FailBefore(Cause::Passing) | Fault::FailAfter(Cause::Passing)) => false,
            // The simulator does not look at the transaction if it refuses a commit.
            Some(Fault::FailBefore(_) | Fault::FailAfter(_)) if question.name == "commit" => false,
            _ => question.answered,
        };
        if let Some((ended, before)) = self.ended.take() {
            // The engine waits for an answer for as long as the lease.
            let is_on_its_way = |question: &Point| {
                self.in_a_task && !question.answered && ended.elapsed() < Duration::from_secs(30)
            };
            let points = p.points();
            let mut later = points[before..].iter();
            let asks = ["check", "commit", "back_to_savepoint"];
            let question = later.find(|point| asks.contains(&point.name));
            if question.is_some_and(|question| is_answered(question) || is_on_its_way(question)) {
                let what = format!("it is called again after {question:?}");
                self.wrong.set(Some(what));
            }
        }
        tx.commit().await?;
        // It was not cut off, so the next question is about its transaction.
        self.ended.set(Some((Instant::now(), p.points().len())));
        match returns {
            None => Ok(()),
            Some(cause) => Err(SimError::new(cause, "no more today").into()),
        }
    }

    /// Explores a program that has one in each start.
    fn explore(
        in_a_task: bool,
        program: impl AsyncFn(Process, Rc<Committing>) -> Result<Report<()>, Error>,
    ) {
        let wrong = Rc::new(Cell::new(None));
        let start = async |p| {
            let function = Committing {
                in_a_task,
                ended: Cell::new(None),
                wrong: Rc::clone(&wrong),
            };
            program(p, Rc::new(function)).await
        };
        // After these the database has forgotten the commit, or cannot be asked.
        let is_known = |fault: &Fault| !matches!(fault, Fault::Failover(_) | Fault::Outage(_));
        let faults = Fault::all().into_iter().filter(is_known);
        let check = |_: &Sim, _: &Case| assert_eq!(wrong.take(), None);
        let explorer = Explorer::new(start, check).faults(faults);
        explorer.processes(2).fails().pairs(100).run();
    }
}

/// Whatever else happens, and whatever the function returns, also if the job comes to the step twice.
#[test]
fn r20_no_fault_gets_it_called_again_after_an_answer() {
    let explore = |returns: Option<Cause>, is_writer: bool, cut_by: CutBy| {
        Committing::explore(false, async |p, own| {
            let work = async |cx: Cx<SimTx>| {
                for _ in 0..2 {
                    let step = cx.step("own");
                    if !is_writer {
                        let work = async |tx: &mut SimTx| own.call(&p, tx, returns).await;
                        cut_by.wait_for(step.tx(work)).await;
                        continue;
                    }
                    // It comes to its commit when the engine looks for the bad item.
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        if items.contains(&2) {
                            tx.fail(Cause::Data).await?;
                        }
                        own.call(&p, tx, returns).await
                    };
                    let items = step.read(records(1..=2)).max_rejects(1);
                    cut_by.wait_for(items.write(write)).await;
                }
                Ok(())
            };
            p.job(cut_by.job(), work).await
        });
    };
    for returns in [None, Some(Cause::Passing), Some(Cause::Data)] {
        for is_writer in [true, false] {
            for cut_by in [CutBy::Nothing, CutBy::Stalled, CutBy::Job] {
                explore(returns, is_writer, cut_by);
            }
        }
    }
}

/// The same if the work on a part is left to a task of its own, which nobody waits for any more after a while.
#[test]
fn r20_no_fault_gets_it_called_again_by_a_task_that_was_left_behind() {
    for returns in [None, Some(Cause::Passing), Some(Cause::Data)] {
        Committing::explore(true, async |p, own| {
            let work = async |cx: Cx<SimTx>| {
                let each = async |part: Part<SimTx>, _: i64| {
                    let (own, p) = (Rc::clone(&own), p.clone());
                    let work = async move |tx: &mut SimTx| own.call(&p, tx, returns).await;
                    let task = spawn_local(async move { part.tx(work).await });
                    timeout(CutBy::AFTER, task).await???;
                    Ok(())
                };
                for _ in 0..2 {
                    let step = cx.step("own").parts(async || Ok(vec![1]));
                    let _ = step.each(1, each).await;
                }
                // For a transaction that begins late.
                sleep(Duration::from_secs(30)).await;
                Ok(())
            };
            let job = p.job(Job::new("job", "1"), work);
            LocalSet::new().run_until(job).await
        });
    }
}

/// The same while the engine looks for a bad item. The writer only does this to a piece of the chunk.
#[tokio::test(start_paused = true)]
async fn r20_a_writer_that_ends_its_transaction_and_fails_is_not_tried_again() {
    let sim = Sim::new(1);
    let pieces = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=4)).max_rejects(4);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            pieces.borrow_mut().push(items.len());
            insert(tx, items).await?;
            if items.len() == 4 {
                return Err(SimError::new(Cause::Data, "4 is bad").into());
            }
            tx.commit().await?;
            Err(passing("busy"))
        };
        items.write(write).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert_eq!(*pieces.borrow(), [4, 2]);
    assert_eq!(sim.keys("rows"), [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn r20_such_a_writer_is_refused_also_when_an_item_is_bad() {
    let end = start(Sim::new(1).process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(4);
        items
            .write(async |tx, items| {
                if items.contains(&3) {
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await?;
                tx.commit().await
            })
            .await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
}

/// A job can have many steps that write.
#[tokio::test(start_paused = true)]
async fn r20_the_error_about_the_transaction_names_the_step() {
    let end = start(Sim::new(1).process("a"), async |step| {
        let items = step.read(records([1]));
        items.write(async |tx, _| tx.commit().await).await
    });
    let error = end.await.error();
    assert!(format!("{error:?}").contains("load"), "{error:?}");
}

/// After an error the database refuses the whole transaction, also if the writer says nothing.
#[tokio::test(start_paused = true)]
async fn r20_a_chunk_does_not_count_as_written_after_a_swallowed_error() {
    for cause in [Cause::Passing, Cause::Data, Cause::Other] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).chunks(3).max_rejects(7);
            items
                .write(async |tx, items| {
                    calls.set(calls.get() + 1);
                    assert!(calls.get() < 100, "it goes round in circles");
                    insert(tx, items).await?;
                    if items.contains(&5) {
                        let _ = tx.fail(cause).await;
                    }
                    Ok(())
                })
                .await
        });
        end.await.error();
        assert_eq!(calls.get(), 2, "the second chunk is refused at once");
        assert!(!sim.completed());
        assert!(sim.rejects().is_empty());
        assert_eq!(sim.parts()[0].position, Some(3.into()));
        assert_eq!(read_written_rejected(&sim), (3, 3, 0));
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
    }
}

// ----- R21 -----

/// Where a bad item turns out to be bad.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Bad {
    Read,
    Work,
    Write,
}

const EACH: [Bad; 3] = [Bad::Read, Bad::Work, Bad::Write];

impl Bad {
    fn reason(self, n: i64) -> String {
        match self {
            Bad::Read => format!("the record {n} is broken"),
            Bad::Work => format!("{n} is not wanted"),
            Bad::Write => format!("the key {n} of taken is there already (Data)"),
        }
    }
}

/// Writes 1 to 9. The items 2, 5 and 8 are bad.
async fn with_bad_items(
    p: Process,
    bad: Bad,
    chunks: usize,
    limit: Option<u64>,
) -> Result<Report<()>, Error> {
    let is_bad = |n: i64, here: Bad| bad == here && [2, 5, 8].contains(&n);
    one_step(&p, async |step| {
        let broken = (1..=9).filter(|n| is_bad(*n, Bad::Read));
        let mut items = step.read(records(1..=9).broken(broken)).chunks(chunks);
        if let Some(limit) = limit {
            items = items.max_rejects(limit);
        }
        let items = items.map(async |n| match is_bad(n, Bad::Work) {
            true => Err(bad.reason(n))?,
            false => Ok(n),
        });
        items
            .write(async |tx, items| {
                for n in items {
                    if is_bad(*n, Bad::Write) {
                        tx.insert("taken", *n, "").await?;
                    }
                    tx.insert("rows", *n, "").await?;
                }
                Ok(())
            })
            .await
    })
    .await
}

fn take_bad_items(sim: &Sim) {
    for n in [2, 5, 8] {
        sim.put("taken", n, "");
    }
}

/// Checks that a start failed because of one bad item too many, and that it says which one. The
/// reason has the number, too, so this looks for it in the rest.
fn is_one_too_many(error: &Error, bad: Bad, n: i64) {
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Function, "{text}");
    let (rest, _) = text.split_once(&bad.reason(n)).expect(&text);
    assert!(rest.contains("load"), "{text}");
    assert!(rest.contains(&n.to_string()), "{text}");
}

#[tokio::test(start_paused = true)]
async fn r21_without_a_limit_the_first_bad_item_ends_the_step_and_is_named() {
    for bad in EACH {
        let sim = Sim::new(1);
        take_bad_items(&sim);
        let load = async |p| with_bad_items(p, bad, 3, None).await;
        let error = sim.process("a").start(load).await.error();
        is_one_too_many(&error, bad, 2);
        assert_eq!(sim.keys("rows"), [1]);
        assert!(sim.rejects().is_empty());
        assert_eq!(sim.parts()[0].position, Some(1.into()));
        assert_eq!(read_written_rejected(&sim), (1, 1, 0));
    }
}

#[tokio::test(start_paused = true)]
async fn r21_each_item_set_aside_is_recorded_with_its_position_the_kind_and_the_reason() {
    for bad in EACH {
        let sim = Sim::new(1);
        take_bad_items(&sim);
        let load = async |p| with_bad_items(p, bad, 3, Some(3)).await;
        sim.process("a").start(load).await.completed();
        assert_eq!(sim.keys("rows"), [1, 3, 4, 6, 7, 9]);
        let rejects = sim.rejects().into_iter();
        let rejects: Vec<_> = rejects.map(|r| (r.position, r.kind, r.reason)).collect();
        let kind = match bad {
            Bad::Read => "read",
            Bad::Work => "work",
            Bad::Write => "write",
        };
        let expected = [2, 5, 8].map(|n| (n.into(), kind, bad.reason(n)));
        assert_eq!(rejects, expected);
        assert_eq!(read_written_rejected(&sim), (9, 6, 3));
    }
}

/// The start is killed at a commit, before or after it took effect. The next ones have to count
/// what was set aside before, and only once.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_counts_over_all_starts() {
    let crashes = [1, 2].map(|nth| [(nth, Fault::DieBefore), (nth, Fault::DieAfter)]);
    for bad in EACH {
        for (nth, fault) in crashes.concat() {
            let sim = Sim::new(1);
            take_bad_items(&sim);
            let two = async |p| with_bad_items(p, bad, 3, Some(2)).await;
            let first = sim.process("a").on("commit", nth, fault);
            assert!(first.start(two).await.died());
            for name in ["b", "c"] {
                let error = sim.process(name).start(two).await.error();
                is_one_too_many(&error, bad, 8);
                assert_eq!(sim.keys("rows"), [1, 3, 4, 6, 7]);
                assert_eq!(rejected(&sim), [2, 5]);
                assert_eq!(read_written_rejected(&sim), (7, 5, 2));
            }
            let three = async |p| with_bad_items(p, bad, 3, Some(3)).await;
            sim.process("d").start(three).await.completed();
            assert_eq!(sim.keys("rows"), [1, 3, 4, 6, 7, 9]);
            assert_eq!(rejected(&sim), [2, 5, 8]);
            assert_eq!(read_written_rejected(&sim), (9, 6, 3));
        }
    }
}

/// 2 and 5 are in the same chunk. What is before 5 is saved, and with it that 2 was set aside.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_counts_within_a_chunk() {
    for bad in EACH {
        let sim = Sim::new(1);
        take_bad_items(&sim);
        let load = async |p| with_bad_items(p, bad, 9, Some(1)).await;
        for name in ["a", "b"] {
            let error = sim.process(name).start(load).await.error();
            is_one_too_many(&error, bad, 5);
            assert_eq!(sim.keys("rows"), [1, 3, 4]);
            assert_eq!(rejected(&sim), [2]);
            assert_eq!(read_written_rejected(&sim), (4, 3, 1));
        }
    }
}

/// The function of 4 fails before anything of the chunk is written, and only then the database
/// refuses 2. In the order of reading 4 is the second one, so it is one too many.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_counts_what_was_found_later_but_read_before() {
    for limit in [1, 2] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).max_rejects(limit);
            let items = items.map(async |n| match n {
                4 => Err(Bad::Work.reason(n))?,
                n => Ok(n),
            });
            let write = async |tx: &mut SimTx, items: &[i64]| {
                if items.contains(&2) {
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            };
            items.write(write).await
        });
        let end = end.await;
        if limit == 2 {
            end.completed();
            assert_eq!(sim.keys("rows"), [1, 3, 5, 6, 7]);
            assert_eq!(rejected(&sim), [2, 4]);
        } else {
            is_one_too_many(&end.error(), Bad::Work, 4);
            assert_eq!(sim.keys("rows"), [1, 3]);
            assert_eq!(rejected(&sim), [2]);
            assert_eq!(read_written_rejected(&sim), (3, 2, 1));
        }
    }
}

/// Every mix of good and bad items in one chunk, with every limit. What happens is what the order in
/// which they were read says: each item is written or set aside until one is too many.
#[tokio::test(start_paused = true)]
async fn r21_the_order_of_reading_counts_for_every_mix_of_bad_items() {
    const KINDS: [Option<Bad>; 4] = [None, Some(Bad::Read), Some(Bad::Work), Some(Bad::Write)];
    for mix in 0..1024_usize {
        let kind = |n: i64| KINDS[mix >> (2 * (n - 1)) & 3];
        for limit in 0..4 {
            let sim = Sim::new(1);
            let end = start(sim.process("a"), async |step| {
                let broken = (1..=5).filter(|n| kind(*n) == Some(Bad::Read));
                let items = step.read(records(1..=5).broken(broken));
                let items = items.max_rejects(limit).map(async |n| match kind(n) {
                    Some(Bad::Work) => Err(Bad::Work.reason(n))?,
                    _ => Ok(n),
                });
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    if items.iter().any(|n| kind(*n) == Some(Bad::Write)) {
                        tx.fail(Cause::Data).await?;
                    }
                    insert(tx, items).await
                };
                items.write(write).await
            });
            let end = end.await;
            let bad: Vec<i64> = (1..=5).filter(|n| kind(*n).is_some()).collect();
            let one_too_many = bad.get(limit as usize).copied();
            let before = |n: &i64| one_too_many.is_none_or(|last| *n < last);
            let good = (1..=5).filter(|n| kind(*n).is_none()).filter(before);
            let kinds: Vec<_> = (1..=5).map(kind).collect();
            let what = format!("{kinds:?}, at most {limit}");
            assert_eq!(sim.keys("rows"), good.collect::<Vec<_>>(), "{what}");
            let aside: Vec<_> = bad.iter().copied().filter(before).collect();
            assert_eq!(rejected(&sim), aside, "{what}");
            match one_too_many {
                None => end.completed(),
                Some(n) => {
                    let text = format!("{:?}", end.error());
                    assert!(
                        text.contains(&format!("the item at {n} ")),
                        "{what}: {text}"
                    );
                }
            }
        }
    }
}

/// Every third row is refused, and each takes 3 ms, as in a database that is far away. To look for
/// all bad ones of the chunk before anything is saved would take longer than an hour.
#[tokio::test(start_paused = true)]
async fn r21_many_bad_items_in_a_chunk_do_not_take_forever() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=1000)).max_rejects(1000);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let bad = items.iter().position(|n| n % 3 == 0);
            let rows = bad.map_or(items.len(), |at| at + 1);
            sleep(Duration::from_millis(3 * rows as u64)).await;
            match bad {
                Some(_) => tx.fail(Cause::Data).await,
                None => Ok(()),
            }
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(read_written_rejected(&sim), (1000, 667, 333));
    assert!(
        sim.elapsed() < Duration::from_secs(300),
        "{:?}",
        sim.elapsed()
    );
}

#[test]
fn r21_the_limit_is_not_passed_whatever_happens() {
    for bad in EACH {
        let load = async move |p| with_bad_items(p, bad, 3, Some(1)).await;
        let explorer = Explorer::new(load, |sim: &Sim, _: &Case| {
            assert_eq!(sim.keys("rows"), [1, 3, 4]);
            assert_eq!(rejected(sim), [2]);
            assert_eq!(read_written_rejected(sim), (4, 3, 1));
        });
        explorer.setup(take_bad_items).pairs(300).fails().run();
    }
}

#[tokio::test(start_paused = true)]
async fn r21_the_limit_counts_for_each_part() {
    let sim = Sim::new(1);
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let files = cx.step("files").parts(async || Ok(vec![0, 10]));
            files
                .each(1, async |part, first: i64| {
                    let source = records(first..first + 5).broken([first + 2]);
                    part.read(source).max_rejects(1).write(insert).await?;
                    Ok(())
                })
                .await?;
            Ok(())
        })
        .await
    };
    sim.process("a").start(load).await.completed();
    assert_eq!(sim.keys("rows"), [0, 1, 3, 4, 10, 11, 13, 14]);
    assert_eq!(rejected(&sim), [2, 12]);
}

/// All items are worked on at the same time, and the later ones are done first. The one that passes
/// the limit is still the second one in the order of reading.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_is_counted_in_the_order_of_reading() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=9)).chunks(3).at_once(9);
        let items = items.max_rejects(1).map(async |n| {
            sleep(Duration::from_secs(10 - n as u64)).await;
            match n {
                2 | 5 | 8 => Err(Bad::Work.reason(n))?,
                n => Ok(n),
            }
        });
        items.write(insert).await
    });
    is_one_too_many(&end.await.error(), Bad::Work, 5);
    assert_eq!(rejected(&sim), [2]);
    assert_eq!(sim.keys("rows"), [1, 3, 4]);
}

/// Every combination of bad items in a chunk of 6. `writes` would show an item that stayed there
/// from one of the smaller pieces.
#[tokio::test(start_paused = true)]
async fn r21_exactly_the_items_to_blame_are_set_aside() {
    for bad in 0..1_i64 << 6 {
        let sim = Sim::new(1);
        let is_bad = |n: &i64| bad >> (n - 1) & 1 == 1;
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=8)).chunks(6).max_rejects(6);
            items
                .write(async |tx, items| {
                    for n in items {
                        if is_bad(n) {
                            tx.fail(Cause::Data).await?;
                        }
                        tx.upsert("rows", *n, "").await?;
                    }
                    Ok(())
                })
                .await
        });
        end.await.completed();
        let (bad, good): (Vec<i64>, Vec<i64>) = (1..=8).partition(is_bad);
        assert_eq!(sim.keys("rows"), good);
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
        assert_eq!(rejected(&sim), bad);
        let counts = (8, good.len() as u64, bad.len() as u64);
        assert_eq!(read_written_rejected(&sim), counts);
    }
}

/// The database takes a sum of at most 10 in one transaction, so no item is bad on its own.
#[tokio::test(start_paused = true)]
async fn r21_items_that_only_do_not_go_together_are_all_written() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records([6, 7, 1, 3, 2])).max_rejects(1);
        items
            .write(async |tx, items| {
                if items.iter().sum::<i64>() > 10 {
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [6, 7, 1, 3, 2]);
    assert!(sim.rejects().is_empty());
}

/// Changes of accounts, in order. A database refuses to change a row twice in one statement, which is what
/// `insert .. on conflict do update` does with a chunk that has an account twice. The last change of each account has to be there,
/// with a limit for bad items and without.
#[tokio::test(start_paused = true)]
async fn r21_the_last_change_counts_if_a_row_comes_twice_in_a_chunk() {
    let changes = [1, 2, 1, 3, 1, 1, 2, 4];
    for limit in [0, 8] {
        for chunks in 1..=9 {
            let sim = Sim::new(1);
            let end = start(sim.process("a"), async |step| {
                let changes = (0..).zip(changes).map(|(at, account)| 10 * at + account);
                let items = step.read(records(changes)).chunks(chunks);
                items
                    .max_rejects(limit)
                    .write(async |tx, items| {
                        let accounts: BTreeSet<_> = items.iter().map(|n| n % 10).collect();
                        if accounts.len() < items.len() {
                            tx.fail(Cause::Data).await?;
                        }
                        for n in items {
                            tx.upsert("accounts", n % 10, n / 10).await?;
                        }
                        Ok(())
                    })
                    .await
            });
            end.await.completed();
            let mut rows = sim.rows("accounts");
            rows.sort_by_key(|row| row.key);
            let rows: Vec<_> = rows.into_iter().map(|row| row.value).collect();
            assert_eq!(rows, ["5", "6", "3", "7"], "chunks of {chunks}");
            assert!(sim.rejects().is_empty(), "chunks of {chunks}");
        }
    }
}

/// 4 is a line of the order 2. The database refuses the order, and then the line has no order.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_needs_one_that_was_set_aside_is_set_aside_as_well() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=5)).max_rejects(2);
        items
            .write(async |tx, items| {
                for n in items {
                    let order = tx.get("rows", 2).await?;
                    if *n == 2 || (*n == 4 && order.is_none()) {
                        tx.fail(Cause::Data).await?;
                    }
                    tx.insert("rows", *n, "").await?;
                }
                Ok(())
            })
            .await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [1, 3, 5]);
    assert_eq!(rejected(&sim), [2, 4]);
}

/// The keys are 1, 2, 3, 0, 1 and 2, and the database only looks at them when the transaction ends.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_is_only_refused_at_the_end_is_found() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=6)).max_rejects(2);
        items
            .write(async |tx, items| {
                for n in items {
                    tx.insert_deferred("rows", n % 4, n).await?;
                }
                Ok(())
            })
            .await
    });
    end.await.completed();
    let rows = sim.rows("rows").into_iter().map(|row| (row.key, row.value));
    let expected = [(1, "1"), (2, "2"), (3, "3"), (0, "4")];
    assert!(rows.eq(expected.map(|(key, value)| (key, value.to_string()))));
    assert_eq!(rejected(&sim), [5, 6]);
    let first = &sim.rejects()[0];
    assert_eq!(first.kind, "write");
    assert_eq!(first.reason, "the key 1 of rows is there already (Data)");
}

/// Writes 4 to 6 as the second chunk. The database refuses 5 so many times. Returns the calls of
/// the writer for this chunk.
async fn calls_when_refused(sim: &Sim, times: usize, limit: u64) -> Vec<Vec<i64>> {
    let calls = RefCell::new(vec![]);
    let left = Cell::new(times);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(3).max_rejects(limit);
        items
            .write(async |tx, items| {
                calls.borrow_mut().push(items.to_vec());
                if items.contains(&5) && left.get() > 0 {
                    left.set(left.get() - 1);
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    let mut calls = calls.into_inner();
    calls.retain(|items| (4..=6).contains(&items[0]));
    calls
}

/// The row that was in the way is gone when the engine tries it with fewer items, or when it tries the item once more on its
/// own.
#[tokio::test(start_paused = true)]
async fn r21_an_item_whose_rival_goes_away_in_time_is_written() {
    for (times, limit) in [(1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1)] {
        let sim = Sim::new(1);
        calls_when_refused(&sim, times, limit).await;
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
        assert!(sim.rejects().is_empty());
        assert!(sim.elapsed() < Duration::from_secs(1), "at once");
    }
}

/// Nothing else is in the transaction when 5 is blamed, and what comes before it is saved already.
#[tokio::test(start_paused = true)]
async fn r21_an_item_is_refused_twice_on_its_own_before_it_is_blamed() {
    let sim = Sim::new(1);
    let calls = calls_when_refused(&sim, usize::MAX, 1).await;
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 6, 7]);
    assert_eq!(rejected(&sim), [5]);
    let expected = [&[4, 5, 6][..], &[4], &[5, 6], &[5], &[5], &[6]];
    assert_eq!(calls, expected);
}

/// The database refuses 5, then something else goes wrong, and then it refuses 5 again. Nobody knows what it would have said in
/// between.
#[tokio::test(start_paused = true)]
async fn r21_an_item_is_refused_twice_in_a_row_before_it_is_blamed() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records([5])).max_rejects(1);
        items
            .write(async |tx, items| {
                calls.set(calls.get() + 1);
                match calls.get() {
                    1 | 3 => tx.fail(Cause::Data).await?,
                    2 => tx.fail(Cause::Passing).await?,
                    _ => {}
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![5], vec![]));
}

/// The database has not seen any item then, whatever its error looks like.
#[tokio::test(start_paused = true)]
async fn r21_no_item_is_to_blame_if_its_transaction_does_not_begin() {
    let sim = Sim::new(1);
    let refused = Fault::FailBefore(Cause::Data);
    let end = start(sim.process("a").on("begin", 1, refused), async |step| {
        let items = step.read(records([5])).max_rejects(1);
        items.write(insert).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Database, "{error}");
    assert!(error.to_string().contains("begin a transaction"), "{error}");
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![], vec![]));
}

/// The row in the way of 5 goes away while the bad item is looked for, and one in the way of 6 comes.
#[tokio::test(start_paused = true)]
async fn r21_the_wrong_item_is_not_blamed_when_others_write_meanwhile() {
    let sim = Sim::new(1);
    let (bad, refused) = (Cell::new(5), Cell::new(0));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(4..=6)).max_rejects(1);
        items
            .write(async |tx, items| {
                if items.contains(&bad.get()) {
                    refused.set(refused.get() + 1);
                    // The whole chunk, then 5 and 6, and then 5 on its own.
                    if refused.get() == 3 {
                        bad.set(6);
                    }
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            })
            .await
    });
    end.await.completed();
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![4, 5], vec![6]));
}

/// The database refuses every item, and each time takes 40 seconds for it. A part that saved nothing before all of them are
/// known would be cut off after the hour.
#[tokio::test(start_paused = true)]
async fn r21_a_long_row_of_bad_items_is_saved_on_the_way() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=100)).max_rejects(100);
        items
            .write(async |tx, _| {
                for _ in 0..2 {
                    sleep(Duration::from_secs(20)).await;
                    tx.get("rows", 0).await?;
                }
                tx.fail(Cause::Data).await
            })
            .await
    });
    end.await.completed();
    assert!(sim.elapsed() > Duration::from_secs(2 * 3600));
    assert_eq!(rejected(&sim), (1..=100).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn r21_an_error_that_says_nothing_about_the_data_is_not_blamed_on_an_item() {
    for of_the_database in [true, false] {
        let sim = Sim::new(1);
        let calls = RefCell::new(vec![]);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).chunks(3).max_rejects(7);
            items
                .write(async |tx, items| {
                    calls.borrow_mut().push(items.to_vec());
                    if items.contains(&5) {
                        match of_the_database {
                            true => tx.fail(Cause::Other).await?,
                            false => Err("the shop is closed")?,
                        }
                    }
                    insert(tx, items).await
                })
                .await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        assert!(sim.rejects().is_empty());
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
        assert_eq!(*calls.borrow(), [[1, 2, 3], [4, 5, 6]]);
    }
}

/// The function of an item has a step of its own. If 5 were set aside when that failed, nobody would
/// ever come to this step again, and the run could not end without it.
#[tokio::test(start_paused = true)]
async fn r21_an_error_of_a_step_is_not_blamed_on_an_item() {
    let resize = async |p: Process, broken: bool| {
        p.job(Job::new("resize", "1"), async |cx| {
            let items = cx
                .step("load")
                .read(records(1..=7))
                .chunks(3)
                .max_rejects(7);
            let items = items.map(async |n| {
                let step = cx.step(format!("resize {n}")).before("load");
                let resized = step.run(async |_| match n {
                    5 if broken => Err("the picture has no size")?,
                    n => Ok(n),
                });
                Ok(resized.await.map_err(|e| ShopError(e.into()))?)
            });
            items.write(insert).await?;
            Ok(())
        })
        .await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = a.start(async |p| resize(p, true).await).await.error();
    assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
    assert!(format!("{error:?}").contains("the picture has no size"));
    assert!(sim.rejects().is_empty());

    let b = sim.process("b");
    b.start(async |p| resize(p, false).await).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

#[tokio::test(start_paused = true)]
async fn r21_a_refused_row_is_found_inside_of_an_error_of_the_job() {
    let sim = Sim::new(1);
    sim.put("rows", 5, "old");
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(3).max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            insert(tx, items).await.map_err(ShopError)?;
            Ok(())
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [5, 1, 2, 3, 4, 6, 7]);
    assert_eq!(sim.rows("rows")[0].value, "old");
    assert_eq!(rejected(&sim), [5]);
    let reason = &sim.rejects()[0].reason;
    assert!(reason.contains("the shop cannot take this order"));
    assert!(reason.contains("the key 5 of rows is there already"));
}

#[tokio::test(start_paused = true)]
async fn r21_a_reason_has_at_most_4000_characters() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records([1])).max_rejects(1);
        let items = items.map(async |_| Err("\u{e9}".repeat(5000).into()));
        items.write(insert).await
    });
    end.await.completed();
    let reason = &sim.rejects()[0].reason;
    assert!((3900..=4000).contains(&reason.chars().count()));
}

// ----- looking for bad items with savepoints -----

/// What one call of a writer got, and whether it has written that.
type Call = (Vec<i64>, bool);

/// Writes 1 to `last` in one chunk, and the database refuses the bad ones. Returns the calls of the writer.
async fn calls_of(p: Process, last: i64, bad: &[i64]) -> Vec<Call> {
    let calls = RefCell::new(vec![]);
    let end = start(p, async |step| {
        let items = step.read(records(1..=last)).max_rejects(last as u64);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let is_bad = items.iter().any(|n| bad.contains(n));
            calls.borrow_mut().push((items.to_vec(), !is_bad));
            insert(tx, items).await?;
            match is_bad {
                true => tx.fail(Cause::Data).await,
                false => Ok(()),
            }
        };
        items.write(write).await
    });
    end.await.completed();
    calls.into_inner()
}

fn points(p: &Process, name: &str) -> usize {
    p.points().iter().filter(|p| p.name == name).count()
}

/// The writer is called for the same items in both ways. But with savepoints only the whole chunk costs a transaction when it is refused, and
/// a bad item, because the last call for that is without one. Everything that was written is saved by itself.
#[tokio::test(start_paused = true)]
async fn r21_what_is_refused_costs_no_transaction_with_savepoints() {
    let mut ways = vec![];
    for has_savepoints in [true, false] {
        let sim = Sim::new(1);
        sim.set_savepoints(has_savepoints);
        let a = sim.process("a");
        let bad = [6, 23, 24, 40];
        let calls = calls_of(a.clone(), 40, &bad).await;
        let good: Vec<_> = (1..=40).filter(|n| !bad.contains(n)).collect();
        assert_eq!((sim.keys("rows"), rejected(&sim)), (good, bad.to_vec()));
        let written = calls.iter().filter(|(_, is_written)| *is_written).count();
        let refused = calls.len() - written;
        // The transaction in which a bad item was found ends before the last call for it.
        let (without, ended) = match has_savepoints {
            true => (1 + bad.len(), 1 + 2 * bad.len()),
            false => (refused, refused),
        };
        assert!(refused > 15, "{calls:?}");
        // There is no item to write with the position of 24, which comes right behind another bad one, nor with that of 40.
        let saves = written + 2;
        let counts = ["commit", "begin", "back_to_savepoint"].map(|name| points(&a, name));
        let expected = [saves, saves + ended, refused - without];
        assert_eq!(counts, expected, "{has_savepoints}: {}", sim.log());
        ways.push(calls);
    }
    assert_eq!(ways[0], ways[1]);
}

/// Somebody who reads over another connection, or has a table for the transaction, must not find what an earlier call has done and not
/// saved. So the transaction is as new for each call, and what was written is saved before the next one.
#[tokio::test(start_paused = true)]
async fn r21_each_call_finds_its_transaction_as_new() {
    let sim = Sim::new(1);
    let (calls, saved) = (RefCell::new(vec![]), RefCell::new(vec![]));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=30)).max_rejects(30);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let call = calls.borrow().len() as i64;
            let mut seen = vec![];
            for before in 0..call {
                let is_there = tx.get("calls", before).await?.is_some();
                seen.extend(is_there.then_some(before));
            }
            assert_eq!(seen, *saved.borrow(), "before call {call}");
            let all: Vec<i64> = sim.keys("calls");
            assert_eq!(all, seen, "somebody else sees the same");
            calls.borrow_mut().push(items.to_vec());
            tx.insert("calls", call, "").await?;
            insert(tx, items).await?;
            // What the writer finds itself leaves the transaction as it is, with all that was done in it.
            if items.iter().any(|n| [11, 27].contains(n)) {
                return Err(bad("nobody has ordered this"));
            }
            if items.iter().any(|n| [3, 12].contains(n)) {
                tx.fail(Cause::Data).await?;
            }
            saved.borrow_mut().push(call);
            Ok(())
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(rejected(&sim), [3, 11, 12, 27]);
    // Everything of a commit is from one call.
    let rows = sim.rows("rows");
    for call in sim.rows("calls") {
        let its = rows.iter().filter(|row| row.commit == call.commit);
        let its: Vec<_> = its.map(|row| row.key).collect();
        assert_eq!(its, calls.borrow()[call.key as usize]);
    }
    assert!(rows.iter().all(|row| row.writes == 1));
}

/// A chunk without bad items is written as ever: in a transaction without a savepoint, and with one call.
#[tokio::test(start_paused = true)]
async fn r21_a_chunk_without_bad_items_has_no_savepoint() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = start(a.clone(), async |step| {
        let items = step.read(records(1..=9)).chunks(3).max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            // Only the second chunk can have one.
            if items[0] < 4 || items[0] > 6 {
                tx.isolate().await?;
            }
            if items.contains(&5) {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(rejected(&sim), [5]);
    let all = a.points();
    let first = all.iter().position(|p| p.name.contains("savepoint"));
    let before = all[..first.expect("there is a bad item")].iter();
    assert_eq!(before.filter(|p| p.name == "commit").count(), 1);
    let last = all.iter().rposition(|p| p.name.contains("savepoint"));
    let after = all[last.unwrap_or(0)..].iter();
    assert!(after.filter(|p| p.name == "commit").count() >= 1);
}

/// What was cut off while a bad item was looked for goes together again, as many items as were written since the last bad one. So a few bad
/// ones in a large chunk cost few calls.
#[tokio::test(start_paused = true)]
async fn r21_pieces_go_together_again_behind_a_bad_item() {
    let calls = calls_of(Sim::new(1).process("a"), 16, &[2, 9]).await;
    let refused = |from, to| ((from..=to).collect::<Vec<i64>>(), false);
    let written = |from, to| ((from..=to).collect::<Vec<i64>>(), true);
    let expected = [
        refused(1, 16),
        refused(1, 8),
        refused(1, 4),
        refused(1, 2),
        written(1, 1),
        refused(2, 2),
        refused(2, 2),
        // One item was written before it, so one piece is enough.
        written(3, 4),
        written(5, 8),
        refused(9, 16),
        refused(9, 12),
        refused(9, 10),
        refused(9, 9),
        refused(9, 9),
        // Six were written since 2, and these are three pieces.
        written(10, 16),
    ];
    assert_eq!(calls, expected);

    // In halves alone these would be 159 calls and 65 saves.
    let a = Sim::new(1).process("a");
    let bad = [70, 141, 233, 318, 407, 555, 600, 724, 861, 990];
    let calls = calls_of(a.clone(), 1000, &bad).await;
    assert!(calls.len() < 150, "{} calls", calls.len());
    assert!(points(&a, "commit") < 50, "{} saves", points(&a, "commit"));
}

/// If the first half of what was refused is written, one of the others has to be bad. So they are not tried as a whole, once there was a bad
/// one in the chunk. Before that two items may only not go together, and then the rest is written with one call.
#[tokio::test(start_paused = true)]
async fn r21_what_has_to_be_refused_is_not_tried() {
    let refused = |from, to| ((from..=to).collect::<Vec<i64>>(), false);
    let written = |from, to| ((from..=to).collect::<Vec<i64>>(), true);
    let calls = calls_of(Sim::new(1).process("a"), 16, &[2, 14]).await;
    let expected = [
        refused(1, 16),
        refused(1, 8),
        refused(1, 4),
        refused(1, 2),
        written(1, 1),
        refused(2, 2),
        refused(2, 2),
        written(3, 4),
        written(5, 8),
        refused(9, 16),
        written(9, 12),
        // Not all four of 13 to 16.
        refused(13, 14),
        written(13, 13),
        refused(14, 14),
        refused(14, 14),
        written(15, 16),
    ];
    assert_eq!(calls, expected);

    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=16)).max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let is_written = !(items.contains(&3) && items.contains(&12));
            calls.borrow_mut().push((items.to_vec(), is_written));
            if !is_written {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    let expected = [refused(1, 16), written(1, 8), written(9, 16)];
    assert_eq!(calls.into_inner(), expected);
}

/// This writer has to come first in its transaction, and that fails behind a savepoint. Whatever it makes of the error, it finds its bad
/// items as it does without savepoints.
#[tokio::test(start_paused = true)]
async fn r21_what_a_writer_says_only_behind_a_savepoint_does_not_count() {
    type Make = fn(BoxError) -> BoxError;
    let made: [(_, Make); 5] = [
        ("as it is", |e| e),
        ("in an error of the job", |e| ShopError(e).into()),
        ("fatal", |e| fatal(e)),
        ("passing", |e| passing(e)),
        ("bad", |e| bad(e)),
    ];
    for (what, make) in made {
        for chunks in [1, 4, 9] {
            let sim = Sim::new(1);
            take_bad_items(&sim);
            let calls = Cell::new(0);
            let end = start(sim.process("a"), async |step| {
                let items = step.read(records(1..=9)).chunks(chunks).max_rejects(3);
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    calls.set(calls.get() + 1);
                    tx.isolate().await.map_err(make)?;
                    for n in items {
                        if [2, 5, 8].contains(n) {
                            tx.insert("taken", *n, "").await?;
                        }
                        tx.insert("rows", *n, "").await?;
                    }
                    Ok(())
                };
                items.write(write).await
            });
            end.await.completed();
            let text = format!("{what}, chunks of {chunks}\n{}", sim.log());
            assert_eq!(sim.keys("rows"), [1, 3, 4, 6, 7, 9], "{text}");
            assert_eq!(rejected(&sim), [2, 5, 8], "{text}");
            let reasons = sim.rejects().into_iter().map(|r| r.reason);
            let expected = [2, 5, 8].map(|n| Bad::Write.reason(n));
            assert!(reasons.eq(expected), "{text}");
            assert!(calls.get() < 40, "{} calls, {text}", calls.get());
        }
    }
}

/// The database refuses 2 only behind a savepoint, for example because a trigger looks at the number of the transaction. Nobody is to blame
/// for that.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_is_only_refused_behind_a_savepoint_is_written() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=8)).max_rejects(8);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            if items.contains(&2) {
                tx.isolate().await.map_err(bad)?;
            }
            if items.contains(&5) {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!((sim.keys("rows").len(), rejected(&sim)), (7, vec![5]));
}

/// The writer takes what it is told behind a savepoint for a bad item. Without one 1 is refused once more, because somebody else has the
/// row for a moment. Neither of these is a reason to blame it, and both together are none.
#[tokio::test(start_paused = true)]
async fn r21_a_refusal_that_can_come_from_the_savepoint_is_not_the_first_of_two() {
    let sim = Sim::new(1);
    let has_a_rival = Cell::new(true);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=8)).max_rejects(8);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            tx.isolate().await.map_err(bad)?;
            let is_refused = match items {
                [1] => has_a_rival.take(),
                items => items.contains(&6),
            };
            if is_refused {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!((sim.keys("rows").len(), rejected(&sim)), (7, vec![6]));
}

/// An error that is not one of the database cannot come from the savepoint. So it ends the step at once, also in the middle of the search.
/// What was written before it is saved, and the next start goes on behind that.
#[tokio::test(start_paused = true)]
async fn r21_what_a_writer_says_itself_ends_the_search_at_once() {
    for (what, is_panic) in [("fatal", false), ("a text", false), ("a panic", true)] {
        let sim = Sim::new(1);
        let (calls, is_closed) = (RefCell::new(vec![]), Cell::new(true));
        let work = async |step: Step<SimTx>| {
            let items = step.read(records(1..=4)).max_rejects(4);
            let write = async |tx: &mut SimTx, items: &[i64]| {
                calls.borrow_mut().push(items.to_vec());
                match (items.len(), what) {
                    _ if !is_closed.get() => {}
                    (4, _) => tx.fail(Cause::Data).await?,
                    (_, "fatal") if items.contains(&3) => Err(fatal("the shop is closed"))?,
                    (_, "a text") if items.contains(&3) => Err("the shop is closed")?,
                    (_, "a panic") if items.contains(&3) => panic!("the shop is closed"),
                    _ => {}
                }
                insert(tx, items).await
            };
            items.write(write).await
        };
        let started = AssertUnwindSafe(start(sim.process("a"), work)).catch_unwind();
        let ended = started.await;
        assert_eq!(ended.is_err(), is_panic, "{what}");
        if let Ok(end) = ended {
            let error = format!("{:?}", end.error());
            assert!(error.contains("the shop is closed"), "{error}");
        }
        let expected = [vec![1, 2, 3, 4], vec![1, 2], vec![3, 4]];
        assert_eq!(calls.take(), expected, "{what}");
        assert_eq!(sim.keys("rows"), [1, 2], "{what}");

        is_closed.set(false);
        start(sim.process("b"), work).await.completed();
        assert_eq!(calls.take(), [[3, 4]], "{what}");
        assert_eq!((sim.keys("rows").len(), rejected(&sim)), (4, vec![]));
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    }
}

/// The function ends its transaction when it gets fewer items, and says that one of them is bad. The savepoint has ended with it, and what
/// was committed stays. So nobody calls the function again, also if the part has another owner by now.
#[tokio::test(start_paused = true)]
async fn r20_a_writer_that_ends_its_transaction_behind_a_savepoint_is_not_called_again() {
    for commits in [true, false] {
        let sim = Sim::new(1);
        let (calls, errors) = (Cell::new(0), RefCell::new(vec![]));
        let work = async |cx: Cx<SimTx>| {
            for _ in 0..2 {
                let items = cx.step("load").read(records(1..=4)).max_rejects(4);
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    calls.set(calls.get() + 1);
                    if items.len() == 4 {
                        tx.fail(Cause::Data).await?;
                    }
                    insert(tx, items).await?;
                    match commits {
                        true => tx.commit().await?,
                        false => tx.rollback().await?,
                    }
                    Err(bad("one of them is bad"))
                };
                let error = items.write(write).await.unwrap_err();
                errors.borrow_mut().push(format!("{error:?}"));
            }
            Ok(())
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        sim.process("a").start(program).await.error();
        let errors = errors.into_inner();
        let text = format!("{errors:?}\n{}", sim.log());
        assert!(
            errors[0].contains("the function has ended the transaction"),
            "{text}"
        );
        assert!(
            errors[1].contains("does not call its function again"),
            "{text}"
        );
        assert_eq!(calls.get(), 2, "{text}");
        let rows: &[i64] = if commits { &[1, 2] } else { &[] };
        assert_eq!((sim.keys("rows"), rejected(&sim)), (rows.to_vec(), vec![]));
    }
}

/// The heart of `a` stands still for a while, so the part belongs to `b` by the time `a` hears that its transaction is as new. Nobody
/// has to ask for room any more then. All the same the function is not called for a part that belongs to somebody else.
#[tokio::test(start_paused = true)]
async fn r12_the_search_ends_if_the_part_gets_lost() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("back_to_savepoint", 1, Fault::Late(20));
    let a = a.on("beat", 2, Fault::HangBefore);
    let a = a.on("beat", 3, Fault::HangBefore);
    let calls = RefCell::new(vec![]);
    let program = async |p: Process, is_slow: bool| {
        one_step(&p, async |step| {
            let items = step.read(records(1..=4)).max_rejects(1);
            let write = async |tx: &mut SimTx, items: &[i64]| {
                if is_slow {
                    calls.borrow_mut().push(items.len());
                }
                // The database ends a transaction of which it hears nothing for too long.
                for _ in 0..if is_slow && items.len() == 2 { 3 } else { 0 } {
                    sleep(Duration::from_secs(10)).await;
                    tx.get("rows", 0).await?;
                }
                if items.contains(&2) {
                    tx.fail(Cause::Data).await?;
                }
                insert(tx, items).await
            };
            items.write(write).await
        })
        .await
    };
    let later = async {
        sleep(Duration::from_secs(1)).await;
        let b = sim.process("b");
        b.start(async |p| program(p, false).await).await.completed();
    };
    let (end, ()) = tokio::join!(a.start(async |p| program(p, true).await), later);
    end.completed();
    assert_eq!(*calls.borrow(), [4, 2], "{}", sim.log());
    assert!(sim.rows("rows").iter().all(|row| row.process == "b"));
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![1, 3, 4], vec![2]));
}

/// Without an answer nobody knows whether another owner has written the same, so 2 is not to blame (R21). The function is called again with
/// the same items, in a new transaction and after a pause.
#[tokio::test(start_paused = true)]
async fn r21_without_an_answer_from_the_savepoint_no_item_is_to_blame() {
    for nth in 1..=2 {
        let sim = Sim::new(1);
        let lost = Fault::FailBefore(Cause::Passing);
        let a = sim.process("a").on("back_to_savepoint", nth, lost);
        let calls = calls_of(a.clone(), 4, &[2]).await;
        let sizes: Vec<_> = calls.iter().map(|(items, _)| items.len()).collect();
        let expected = match nth {
            1 => [4, 2, 2, 1, 1, 1, 2],
            // 2 is refused on its own, then nobody knows, and then it is refused twice in a row.
            _ => [4, 2, 1, 1, 1, 1, 2],
        };
        assert_eq!(sizes, expected, "{}", sim.log());
        assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![1, 3, 4], vec![2]));
    }
}

/// Nine items in one chunk, of which three are bad, with two processes and any two faults.
#[test]
fn r21_exactly_the_bad_items_are_set_aside_whatever_happens() {
    let load = async |p| with_bad_items(p, Bad::Write, 9, Some(3)).await;
    let explorer = Explorer::new(load, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [1, 3, 4, 6, 7, 9]);
        assert_eq!(rejected(sim), [2, 5, 8]);
        assert_eq!(read_written_rejected(sim), (9, 6, 3));
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    });
    explorer.setup(take_bad_items).processes(2).pairs(300).run();
}

// ----- what a job says about its errors, and how often an item is tried -----

/// Four items are worked on at the same time. 3 is refused twice because the service is busy, and by then the others are done or
/// under way. Only 3 is asked about again.
#[tokio::test(start_paused = true)]
async fn r19_only_the_item_that_failed_is_worked_on_again() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=12)).chunks(12).at_once(4);
        let items = items.map(async |n| {
            calls.borrow_mut().push(n);
            let times = calls.borrow().iter().filter(|m| **m == n).count();
            // The ones after it have been asked about by the time it is refused.
            sleep(Duration::from_millis(10)).await;
            match n == 3 && times < 3 {
                true => Err(passing("busy")),
                false => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), (1..=12).collect::<Vec<_>>());
    let mut calls = calls.into_inner();
    calls.sort_unstable();
    let once = (1..=12).filter(|n| *n != 3);
    let mut expected: Vec<_> = once.chain([3; 3]).collect();
    expected.sort_unstable();
    assert_eq!(calls, expected);
}

/// The service is away for a while. In each try it is asked once for each item that is worked on at the same time, and not for all of
/// the chunk.
#[tokio::test(start_paused = true)]
async fn r19_a_service_that_is_away_is_not_asked_about_every_item() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=1000)).at_once(5);
        let items = items.map(async |n| {
            calls.set(calls.get() + 1);
            sleep(Duration::from_millis(1)).await;
            match sim.elapsed() < Duration::from_secs(10) {
                true => Err(passing("busy")),
                false => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(read_written_rejected(&sim), (1000, 1000, 0));
    // The pauses are 0.2, 0.8, 3.2 and 12.8 seconds, so there are four rounds in 10 seconds. In each of them five calls fail in a row
    // before the other four are done that were begun meanwhile.
    assert!(calls.get() <= 1000 + 4 * 9, "{}", calls.get());
}

/// The source has another record at the place of 3 when it is read again. What was found out about the ones behind it does not count
/// for others.
#[tokio::test(start_paused = true)]
async fn r19_what_is_known_of_an_item_does_not_count_for_another_one() {
    let sim = Sim::new(1);
    let reads = AtomicI64::new(0);
    let end = start(sim.process("a"), async |step| {
        let page = |after: Option<i64>| {
            let third = if reads.fetch_add(1, Relaxed) == 0 {
                3
            } else {
                4
            };
            let page = [1, 2, third, 5].into_iter().filter(|n| Some(*n) > after);
            ready(Ok(page.collect::<Vec<_>>()))
        };
        let items = step.read(pages("id", page, |n| *n)).at_once(4);
        let calls = Cell::new(0);
        let items = items.map(async |n| {
            calls.set(calls.get() + 1);
            let is_first = calls.get() <= 4;
            sleep(Duration::from_millis(10)).await;
            match n == 2 && is_first {
                true => Err(passing("busy")),
                false => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 4, 5]);
}

/// The service always says for 2 that it is busy. With a limit it is a bad item after so many tries, and without one the step
/// fails.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_was_tried_often_enough_is_to_blame() {
    for tries in [None, Some(1), Some(4)] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(1);
            let items = match tries {
                Some(tries) => items.tries(tries),
                None => items,
            };
            let items = items.map(async |n| match n {
                2 => {
                    calls.set(calls.get() + 1);
                    Err(passing("busy"))
                }
                n => Ok(n),
            });
            items.write(insert).await
        });
        let Some(tries) = tries else {
            assert_eq!(end.await.error().kind(), ErrorKind::Function);
            assert!(sim.rejects().is_empty());
            continue;
        };
        end.await.completed();
        assert_eq!(calls.get(), tries);
        assert_eq!(sim.keys("rows"), [1, 3]);
        assert_eq!(rejected(&sim), [2]);
        let reason = &sim.rejects()[0].reason;
        let expected = if tries == 1 {
            "busy"
        } else {
            "it was tried 4 times: busy"
        };
        assert_eq!(reason, expected);
    }
}

/// What a function says about its error counts more than what the error looks like.
#[tokio::test(start_paused = true)]
async fn r21_the_job_can_say_who_is_to_blame() {
    let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
    for (error, is_bad) in [
        // The host is one that only this item names.
        (bad(refused()), true),
        (bad(passing("busy")), true),
        (ShopError(bad(refused())).into(), true),
        ("status 404".into(), true),
        (fatal("the password is wrong"), false),
        (fatal(refused()), false),
        (ShopError(fatal("the password is wrong")).into(), false),
    ] {
        let text = format!("{error:?}");
        let sim = Sim::new(1);
        let (calls, error) = (Cell::new(0), RefCell::new(Some(error)));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(3);
            let items = items.map(async |n| match n {
                2 => {
                    calls.set(calls.get() + 1);
                    Err(error.take().expect("it is called once"))
                }
                n => Ok(n),
            });
            items.write(insert).await
        });
        let end = end.await;
        assert_eq!(calls.get(), 1, "{text}");
        if is_bad {
            end.completed();
            assert_eq!(rejected(&sim), [2], "{text}");
            assert_eq!(sim.keys("rows"), [1, 3], "{text}");
        } else {
            let error = end.error();
            assert_eq!(error.kind(), ErrorKind::Function, "{text}");
            assert!(
                format!("{error:?}").contains("the item at 2 failed"),
                "{error:?}"
            );
            assert!(sim.rejects().is_empty(), "{text}");
            assert_eq!(sim.keys("rows"), [1], "{text}");
        }
    }
}

/// The writer finds out itself that there is no account 3 or 6. The engine finds the items as it does for the database. If the writer
/// says that it is no use, it does not look.
#[tokio::test(start_paused = true)]
async fn r21_a_writer_can_say_that_an_item_is_bad() {
    for is_bad in [true, false] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=7)).max_rejects(2);
            items
                .write(async |tx, items| {
                    calls.set(calls.get() + 1);
                    insert(tx, items).await?;
                    match items.iter().find(|n| **n % 3 == 0) {
                        Some(n) if is_bad => Err(bad(format!("there is no account {n}"))),
                        Some(_) => Err(fatal("the table is not there")),
                        None => Ok(()),
                    }
                })
                .await
        });
        let end = end.await;
        if is_bad {
            end.completed();
            assert_eq!(sim.keys("rows"), [1, 2, 4, 5, 7]);
            assert_eq!(rejected(&sim), [3, 6]);
            assert_eq!(sim.rejects()[1].reason, "there is no account 6");
        } else {
            assert_eq!(end.error().kind(), ErrorKind::Function);
            assert_eq!((calls.get(), sim.keys("rows")), (1, vec![]));
        }
    }
}

/// Each of the three files may have two bad items, and all of them together three. Whatever kind they are, and also in the next start.
#[tokio::test(start_paused = true)]
async fn r21_all_parts_of_a_step_can_share_a_limit() {
    for bad in EACH {
        let sim = Sim::new(1);
        take_bad_items(&sim);
        for n in [11, 12, 21] {
            sim.put("taken", n, "");
        }
        let load = async |p: Process, most: u64| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![0, 10, 20]));
                let each = async |part: Part<SimTx>, first: i64| {
                    let is_bad = |n: i64| [2, 5, 11, 12, 21].contains(&n);
                    let broken = (0..30).filter(|n| bad == Bad::Read && is_bad(*n));
                    let items = part.read(records(first + 1..=first + 5).broken(broken));
                    let items =
                        items
                            .max_rejects(2)
                            .map(async |n| match bad == Bad::Work && is_bad(n) {
                                true => Err(bad.reason(n))?,
                                false => Ok(n),
                            });
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        for n in items {
                            if bad == Bad::Write && is_bad(*n) {
                                tx.insert("taken", *n, "").await?;
                            }
                            tx.insert("rows", *n, "").await?;
                        }
                        Ok(())
                    };
                    items.write(write).await?;
                    Ok(())
                };
                files.max_rejects(most).each(1, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        for name in ["a", "b"] {
            let error = sim
                .process(name)
                .start(async |p| load(p, 3).await)
                .await
                .error();
            let text = format!("{error:?}");
            let says = "and 3 were set aside in all parts of the step before, which is the limit";
            assert!(
                text.contains(says) && text.contains("the item at 12 "),
                "{text}"
            );
            assert_eq!(rejected(&sim), [2, 5, 11]);
        }
        sim.process("c")
            .start(async |p| load(p, 5).await)
            .await
            .completed();
        assert_eq!(rejected(&sim), [2, 5, 11, 12, 21]);
    }
}

/// The items are in a step inside of each part. The limit of all parts does not know of those, so such a step cannot set anything aside,
/// and says so before it has read anything. Without a limit of its own there is nothing to refuse.
#[tokio::test(start_paused = true)]
async fn r30_a_step_inside_of_a_part_cannot_pass_the_limit_of_all_parts() {
    for most in [0, 2] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![0, 10, 20]));
                let each = async |part: Part<SimTx>, first: i64| {
                    let items = part.step("load").read(records(first + 1..=first + 5));
                    let items =
                        items
                            .max_rejects(most)
                            .map(async |n| match most > 0 && n % 2 == 0 {
                                true => Err(format!("{n} is bad"))?,
                                false => Ok(n),
                            });
                    items.write(insert).await?;
                    Ok(())
                };
                files.max_rejects(1).each(1, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = sim.process("a").start(load).await;
        if most == 0 {
            end.completed();
            continue;
        }
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert!(format!("{error:?}").contains("Part::read"), "{error:?}");
        assert_eq!((rejected(&sim), sim.keys("rows").len()), (vec![], 0));
    }
}

/// The password is wrong, and it is the same one for all ten parts. The first one says that it is no use to go on, so the step ends at
/// once, and nobody asks the service nine times more. The same if a step inside of the first part says so, together with another error.
#[tokio::test(start_paused = true)]
async fn r21_a_step_with_parts_ends_at_once_when_it_is_no_use_to_go_on() {
    for is_inside in [false, true] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let ask = async |part: Part<SimTx>, first: i64| {
                    let items = part.read(records(10 * first + 1..=10 * first + 5));
                    let items = items.map(async |_| {
                        calls.set(calls.get() + 1);
                        Err::<i64, _>(fatal("the password is wrong"))
                    });
                    items.write(insert).await?;
                    Ok(())
                };
                let each = async |part: Part<SimTx>, first: i64| {
                    if !is_inside {
                        return ask(part, first).await;
                    }
                    let rows = part.step("rows").parts(async || Ok(vec![0, 1]));
                    let one = async |part: Part<SimTx>, n: i64| match n {
                        0 => Err("it is broken")?,
                        _ => ask(part, first).await,
                    };
                    rows.each(1, one).await?;
                    Ok(())
                };
                let files = cx.step("files").parts(async || Ok((0..10).collect()));
                files.each(1, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        sim.process("a").start(program).await.error();
        assert_eq!(calls.get(), 1, "inside: {is_inside}");
    }
}

/// Two parts are worked on at the same time, and each has two bad items in each chunk. Both together may set aside ten. They do not know
/// of each other's items before these are saved, so each of them can pass this by one chunk, and not by more.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_of_all_parts_is_passed_by_one_chunk_for_each_part_at_most() {
    for each_result in [false, true] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![0, 100]));
                let is_bad = |n: i64| n % 2 == 0;
                let each = async |part: Part<SimTx>, first: i64| {
                    let items = part
                        .read(records(first + 1..=first + 40))
                        .chunks(4)
                        .max_rejects(20);
                    if each_result {
                        let result = |n: &i64| match is_bad(*n) {
                            true => Err("it is bad".into()),
                            false => Ok(()),
                        };
                        let write = async |_: &mut SimTx, items: &[i64]| {
                            Ok(items.iter().map(result).collect())
                        };
                        items.write_each(write).await?;
                    } else {
                        let items = items.map(async |n| match is_bad(n) {
                            true => Err("it is bad")?,
                            false => Ok(n),
                        });
                        items.write(insert).await?;
                    }
                    Ok(())
                };
                files.max_rejects(10).each(2, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = sim.process("a").start(load).await;
        assert!(
            (10..=10 + 2 * 2).contains(&rejected(&sim).len()),
            "{} set aside, single results: {each_result}",
            rejected(&sim).len()
        );
        end.error();
    }
}

/// 3 is set aside when it is worked on. After that the database refuses 2, which comes before it, so 3 is one too many. What is stored is
/// masked. The error that the start returns stays as it is, with the error of the function behind it.
#[tokio::test(start_paused = true)]
async fn r31_the_error_of_an_item_that_was_set_aside_before_stays_as_it_is() {
    let sim = Sim::new(1);
    sim.put("rows", 2, "");
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("step").read(records(1..=5)).max_rejects(1);
            let items = items.map(async |n| match n {
                3 => Err(ShopError("the card 4711 is blocked".into()).into()),
                _ => Ok(n),
            });
            items.write(insert).await?;
            Ok(())
        };
        let job = Job::new("job", "1").mask(|text| text.replace("4711", "****"));
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    let stored = sim.starts()[0].failure.clone().unwrap_or_default();
    assert!(stored.contains("the card **** is blocked"), "{stored}");
    let text = format!("{error:?}");
    assert!(text.contains("the card 4711 is blocked"), "{text}");
    let source = error.source().and_then(|e| e.downcast_ref::<ShopError>());
    assert!(source.is_some(), "the error of the job is gone: {text}");
}

/// The service always says for 2 that it is busy, and the item may be tried forty times. After that it is a bad one like any other.
#[tokio::test(start_paused = true)]
async fn r21_an_item_is_tried_as_often_as_the_job_says() {
    for tries in [20, 40] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(1).tries(tries);
            let items = items.map(async |n| match n {
                2 => {
                    calls.set(calls.get() + 1);
                    Err(passing("busy"))
                }
                n => Ok(n),
            });
            items.write(insert).await
        });
        let end = end.await;
        assert_eq!(calls.get(), tries, "in {:?}", sim.elapsed());
        end.completed();
        assert_eq!(rejected(&sim), [2]);
    }
}

// ----- writing with a result for each item -----

/// A number and why it cannot be written.
type Refused = (i64, fn() -> BoxError);

/// Writes 1 to 10 in chunks of 5. The function says of these numbers that they cannot be written, and why. The calls are what it
/// was given.
async fn write_each(
    p: Process,
    max_rejects: u64,
    refused: &[Refused],
    calls: &RefCell<Vec<Vec<i64>>>,
) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let items = cx.step("step").read(p.numbers(1..=10)).chunks(5);
        let items = items.max_rejects(max_rejects).map(async |n| match n {
            6 if max_rejects > 9 => Err("6 is not worked on")?,
            n => Ok(n),
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            calls.borrow_mut().push(items.to_vec());
            let mut results = vec![];
            for n in items {
                let why = refused.iter().find(|(m, _)| m == n);
                results.push(match why {
                    Some((_, why)) => Err(why()),
                    None => tx.insert("rows", *n, "").await,
                });
            }
            p.point("written").await?;
            Ok(results)
        };
        items.write_each(write).await?;
        Ok(())
    };
    p.job(Job::new("job", "1"), work).await
}

/// The bad ones are set aside with the chunk they are in, and every chunk is written once.
#[tokio::test(start_paused = true)]
async fn r21_a_function_can_say_which_items_were_not_written() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let refused: [Refused; 3] = [
        (3, || "3 is negative".into()),
        (4, || bad(passing("4 is unknown"))),
        (10, || "10 is late".into()),
    ];
    let program = async |p| write_each(p, 10, &refused, &calls).await;
    sim.process("a").start(program).await.completed();
    assert_eq!(calls.into_inner(), [vec![1, 2, 3, 4, 5], vec![7, 8, 9, 10]]);
    assert_eq!(sim.keys("rows"), [1, 2, 5, 7, 8, 9]);
    let rejects: Vec<_> = sim
        .rejects()
        .into_iter()
        .map(|r| (r.position, r.kind, r.reason))
        .collect();
    let expected = [
        (3, "write", "3 is negative"),
        (4, "write", "4 is unknown"),
        (6, "work", "6 is not worked on"),
        (10, "write", "10 is late"),
    ];
    assert_eq!(
        rejects,
        expected.map(|(n, kind, why)| (n.into(), kind, why.to_owned()))
    );
    assert_eq!(read_written_rejected(&sim), (10, 6, 4));
}

/// 4 is one too many, or ends the step for another reason. What is before it is saved, and nothing behind it. The next start
/// goes on there.
#[tokio::test(start_paused = true)]
async fn r21_what_is_before_the_item_that_ends_the_step_is_saved() {
    let too_many: fn() -> BoxError = || "4 is negative".into();
    let ends: fn() -> BoxError = || fatal("the table is full");
    for (why, most, says) in [
        (
            too_many,
            1,
            "the item at 4 cannot be written, and 1 were set aside before, which is the limit",
        ),
        (ends, 3, "the item at 4 cannot be written"),
    ] {
        let sim = Sim::new(1);
        let calls = RefCell::new(vec![]);
        let refused: [Refused; 3] = [(2, || "2 is negative".into()), (4, why), (5, too_many)];
        let program = async |p| write_each(p, most, &refused, &calls).await;
        for name in ["a", "b"] {
            let error = sim.process(name).start(program).await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Function, "{text}");
            assert!(text.contains(says), "{text}");
            assert_eq!(sim.keys("rows"), [1, 3]);
            assert_eq!(rejected(&sim), [2]);
        }
        let program = async |p| write_each(p, 9, &[], &calls).await;
        sim.process("c").start(program).await.completed();
        assert_eq!(sim.keys("rows"), [1, 3, 4, 5, 6, 7, 8, 9, 10]);
    }
}

/// The first one too many has failed before, in the function that works on it. The ones that the writer does not like are around it.
#[tokio::test(start_paused = true)]
async fn r21_the_first_one_too_many_counts_whoever_says_so() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=5)).max_rejects(1);
        let items = items.map(async |n| match n {
            3 => Err("3 is not worked on")?,
            n => Ok(n),
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let mut results = vec![];
            for n in items {
                results.push(match [2, 5].contains(n) {
                    true => Err(format!("{n} is not written").into()),
                    false => tx.insert("rows", *n, "").await,
                });
            }
            Ok(results)
        };
        items.write_each(write).await
    });
    let text = format!("{:?}", end.await.error());
    assert!(
        text.contains("the item at 3 failed, and 1 were set aside before"),
        "{text}"
    );
    assert!(text.contains("3 is not worked on"), "{text}");
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![1], vec![2]));
}

/// A deadlock undoes the whole transaction, whatever item it is about. So all of them are written again.
#[tokio::test(start_paused = true)]
async fn r19_a_passing_error_of_one_item_is_about_the_whole_transaction() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=5)).max_rejects(5);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            calls.set(calls.get() + 1);
            insert(tx, items).await?;
            let result = |n: &i64| match n {
                2 => Err("2 is negative".into()),
                4 if calls.get() < 3 => Err(passing("a deadlock")),
                _ => Ok(()),
            };
            Ok(items.iter().map(result).collect())
        };
        items.write_each(write).await
    });
    end.await.completed();
    assert_eq!(calls.get(), 3);
    assert_eq!(rejected(&sim), [2]);
    assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
}

/// The function can also leave it to the engine to find the bad item, for example with one statement for all of them.
#[tokio::test(start_paused = true)]
async fn r21_an_error_of_the_function_itself_is_about_all_items() {
    let sim = Sim::new(1);
    sim.put("rows", 3, "");
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=5)).max_rejects(5);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            insert(tx, items).await?;
            Ok(items.iter().map(|_| Ok(())).collect())
        };
        items.write_each(write).await
    });
    end.await.completed();
    assert_eq!(rejected(&sim), [3]);
    assert_eq!(sim.keys("rows"), [3, 1, 2, 4, 5]);
}

#[tokio::test(start_paused = true)]
async fn r30_a_writer_has_to_return_one_result_for_each_item() {
    for results in [0, 2, 4] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(3);
            let write = async |_: &mut SimTx, _: &[i64]| Ok((0..results).map(|_| Ok(())).collect());
            items.write_each(write).await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert_eq!(read_written_rejected(&sim), (0, 0, 0));
    }
}

/// The database refuses 2 in a savepoint, and the function goes on without it. The answer to the commit is lost, and the question what
/// became of it fails for good. So nobody looks for the item now, and nothing is written once more. The next start finds that all of
/// it is there.
#[tokio::test(start_paused = true)]
async fn r18_no_item_is_looked_for_if_nobody_knows_what_became_of_the_chunk() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |step: Step<SimTx>| {
        let items = step.read(records(1..=3)).max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            calls.set(calls.get() + 1);
            let mut results = vec![];
            for n in items {
                results.push(match n {
                    2 => Err(SimError::new(Cause::Data, "2 is there already").into()),
                    _ => tx.insert("rows", *n, "").await,
                });
            }
            Ok(results)
        };
        items.write_each(write).await
    };
    let a = sim.process("a");
    let a = a.on("commit", 1, Fault::FailAfter(Cause::Passing));
    let a = a.on("settle", 1, Fault::FailBefore(Cause::Other));
    let error = start(a, work).await.error();
    assert_eq!(error.kind(), ErrorKind::Database, "{error:?}");
    assert_eq!(calls.get(), 1);
    start(sim.process("b"), work).await.completed();
    assert_eq!(calls.get(), 1);
    assert_eq!((sim.keys("rows"), rejected(&sim)), (vec![1, 3], vec![2]));
}

#[test]
fn r16_items_with_single_results_are_written_exactly_once_whatever_happens() {
    let refused: [Refused; 2] = [(3, || "3 is negative".into()), (8, || "8 is late".into())];
    let program = async move |p| write_each(p, 2, &refused, &RefCell::default()).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [1, 2, 4, 5, 6, 7, 9, 10]);
        assert_eq!(rejected(sim), [3, 8]);
        assert_eq!(read_written_rejected(sim), (10, 8, 2));
    });
    explorer.processes(2).pairs(300).run();
}

/// The database says something about 2 that looks like a mistake of the program. The job knows better and says that this item is to blame.
#[tokio::test(start_paused = true)]
async fn r21_the_job_can_blame_an_item_for_any_error_of_the_database() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let write = async |_: &mut SimTx, items: &[i64]| {
            let result = |n: &i64| match n {
                2 => Err(bad(SimError::new(
                    Cause::Other,
                    "there is no such currency",
                ))),
                _ => Ok(()),
            };
            Ok(items.iter().map(result).collect())
        };
        let items = step.read(records(1..=5)).max_rejects(1);
        items.write_each(write).await
    });
    end.await.completed();
    assert_eq!(rejected(&sim), [2]);
}

/// The table is not there. This says nothing about the items, so none of them is to blame, whichever function finds it out.
#[tokio::test(start_paused = true)]
async fn r21_an_error_that_says_nothing_about_the_data_is_not_blamed_on_items_with_single_results()
{
    for each in [false, true] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=5)).max_rejects(5);
            let missing = || SimError::new(Cause::Other, "the table is not there");
            if !each {
                return items.write(async |_, _| Err(missing().into())).await;
            }
            // As the example in the documentation does it, with a savepoint for each item.
            let write = async |_: &mut SimTx, items: &[i64]| {
                Ok(items.iter().map(|_| Err(missing().into())).collect())
            };
            items.write_each(write).await
        });
        let end = end.await;
        let aside = rejected(&sim);
        assert!(
            aside.is_empty(),
            "{aside:?} set aside, single results: {each}"
        );
        end.error();
    }
}

/// The function hears of the wish to stop, and writes its chunk all the same, because that does not take long. 3 is a bad item, and
/// there may be five. So the start was stopped, as with every other way to find a bad item, and has not failed.
#[tokio::test(start_paused = true)]
async fn r29_a_bad_item_with_a_result_of_its_own_does_not_make_a_stopped_start_fail() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("called", 1, Fault::Stop);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("step").read(records(1..=5)).max_rejects(5);
            let write = async |tx: &mut SimTx, items: &[i64]| {
                p.point("called").await?;
                sleep(Duration::from_millis(10)).await;
                assert!(cx.stopping());
                let mut results = vec![];
                for n in items {
                    results.push(match n {
                        3 => Err("3 is negative".into()),
                        _ => tx.insert("rows", *n, "").await,
                    });
                }
                Ok(results)
            };
            items.write_each(write).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let error = a.start(program).await.error();
    let ending = sim.starts()[0].ending;
    let expected = (ErrorKind::Stopped, Some("stopped"));
    assert_eq!((error.kind(), ending), expected, "{error:?}");
}

/// 1 is busy for a long time, and 2 says that the password is wrong. So it is no use to go on, and the step ends at once with this
/// reason, whether the functions work on the items or write them.
#[tokio::test(start_paused = true)]
async fn r21_no_use_to_go_on_counts_more_than_an_item_that_is_busy() {
    for each in [false, true] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let says = |n: i64| {
            calls.set(calls.get() + 1);
            match n {
                1 => Err(passing("busy")),
                2 => Err(fatal("the password is wrong")),
                _ => Ok(()),
            }
        };
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3));
            if each {
                let write = async |_: &mut SimTx, items: &[i64]| {
                    Ok(items.iter().map(|n| says(*n)).collect())
                };
                return items.write_each(write).await;
            }
            let items = items.at_once(3).map(async |n| {
                let said = says(n);
                sleep(Duration::from_millis(10)).await;
                said.map(|()| n)
            });
            items.write(insert).await
        });
        let text = format!("{:?}", end.await.error());
        let (took, calls) = (sim.elapsed(), calls.get());
        assert!(
            text.contains("the password is wrong") && took < Duration::from_secs(10),
            "single results: {each}, {calls} calls in {took:?}: {text}"
        );
    }
}

/// The database goes away for good, right after a chunk was written. The start has two minutes, whichever call notices it first.
#[tokio::test(start_paused = true)]
async fn r19_a_start_without_a_database_ends_after_two_minutes_also_while_it_counts() {
    for point in ["commit", "rejected"] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![0]));
                let each = async |part: Part<SimTx>, _: i64| {
                    let write = async |_: &mut SimTx, items: &[i64]| {
                        let result = |n: &i64| match n {
                            3 => Err("3 is negative".into()),
                            _ => Ok(()),
                        };
                        Ok(items.iter().map(result).collect())
                    };
                    let items = part.read(records(1..=5)).max_rejects(1);
                    items.write_each(write).await?;
                    Ok(())
                };
                files.max_rejects(1).each(1, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let a = sim.process("a").on(point, 1, Fault::Outage(100_000));
        let error = a.start(load).await.error();
        assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
        let took = sim.elapsed().as_secs();
        assert!((115..=135).contains(&took), "away at `{point}`: {took} s");
    }
}

/// The functions run another job for each item, and the one for 2 fails because a line of its own is bad. The error is one of the engine, so
/// no item of this step is to blame, whichever function returns it.
#[tokio::test(start_paused = true)]
async fn r21_an_error_of_another_job_is_not_blamed_on_an_item() {
    for way in ["map", "write each", "write"] {
        let sim = Sim::new(1);
        let p = sim.process("a");
        let other = async |n: i64| -> Result<()> {
            let work = async |cx: Cx<SimTx>| {
                let lines = cx.step("lines").read(records([1]));
                let lines = lines.map(async |line| match n {
                    2 => Err(bad("the line is broken")),
                    _ => Ok(line),
                });
                lines.write(async |_, _| Ok(())).await?;
                Ok(())
            };
            let job = Job::new("other", n).run(&p, work);
            let _: Report<()> = Box::pin(job).await?;
            Ok(())
        };
        let end = start(p.clone(), async |step| {
            let items = step.read(records(1..=3)).max_rejects(3);
            match way {
                "map" => {
                    let items = items.map(async |n| other(n).await.map(|()| n));
                    items.write(async |_, _| Ok(())).await
                }
                "write each" => {
                    let write = async |_: &mut SimTx, items: &[i64]| {
                        let mut results = vec![];
                        for n in items {
                            results.push(other(*n).await);
                        }
                        Ok(results)
                    };
                    items.write_each(write).await
                }
                _ => {
                    let write = async |_: &mut SimTx, items: &[i64]| {
                        for n in items {
                            other(*n).await?;
                        }
                        Ok(())
                    };
                    items.write(write).await
                }
            }
        });
        let end = end.await;
        let aside = sim.rejects();
        assert!(aside.is_empty(), "{way}: {aside:?}");
        end.error();
    }
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! { "chunks.rs":
        r16_data_position_counts_and_rejects_are_saved_in_one_transaction
        r16_what_was_read_before_a_failure_is_saved_first
        r16_every_item_has_its_effect_once_whatever_happens
        r16_the_items_of_parts_have_their_effect_once_whatever_happens
        r16_the_items_of_steps_in_parts_have_their_effect_once_whatever_happens
        r17_the_writer_is_never_called_without_items
        r19_the_two_minutes_begin_anew_while_a_bad_item_is_looked_for
        r20_a_function_that_ends_its_transaction_and_fails_is_not_called_again
        r20_nor_does_the_job_get_it_called_again
        r20_no_fault_gets_it_called_again_after_an_answer
        r20_a_writer_that_ends_its_transaction_and_fails_is_not_tried_again
        r20_such_a_writer_is_refused_also_when_an_item_is_bad
        r20_a_chunk_does_not_count_as_written_after_a_swallowed_error
        r21_without_a_limit_the_first_bad_item_ends_the_step_and_is_named
        r21_each_item_set_aside_is_recorded_with_its_position_the_kind_and_the_reason
        r21_the_limit_counts_over_all_starts
        r21_the_limit_counts_within_a_chunk
        r21_the_limit_counts_what_was_found_later_but_read_before
        r21_the_order_of_reading_counts_for_every_mix_of_bad_items
        r21_many_bad_items_in_a_chunk_do_not_take_forever
        r21_the_limit_is_not_passed_whatever_happens
        r21_the_limit_counts_for_each_part
        r21_the_limit_is_counted_in_the_order_of_reading
        r21_exactly_the_items_to_blame_are_set_aside
        r21_items_that_only_do_not_go_together_are_all_written
        r21_the_last_change_counts_if_a_row_comes_twice_in_a_chunk
        r21_an_item_that_needs_one_that_was_set_aside_is_set_aside_as_well
        r21_an_item_that_is_only_refused_at_the_end_is_found
        r21_an_item_whose_rival_goes_away_in_time_is_written
        r21_an_item_is_refused_twice_on_its_own_before_it_is_blamed
        r21_an_item_is_refused_twice_in_a_row_before_it_is_blamed
        r21_no_item_is_to_blame_if_its_transaction_does_not_begin
        r21_the_wrong_item_is_not_blamed_when_others_write_meanwhile
        r21_a_long_row_of_bad_items_is_saved_on_the_way
        r21_an_error_that_says_nothing_about_the_data_is_not_blamed_on_an_item
        r21_an_error_of_a_step_is_not_blamed_on_an_item
        r21_a_refused_row_is_found_inside_of_an_error_of_the_job
        r21_a_reason_has_at_most_4000_characters
        r21_an_item_that_was_tried_often_enough_is_to_blame
        r21_the_job_can_say_who_is_to_blame
        r21_a_writer_can_say_that_an_item_is_bad
        r21_all_parts_of_a_step_can_share_a_limit
        r21_a_step_with_parts_ends_at_once_when_it_is_no_use_to_go_on
        r21_the_limit_of_all_parts_is_passed_by_one_chunk_for_each_part_at_most
        r31_the_error_of_an_item_that_was_set_aside_before_stays_as_it_is
        r21_each_call_finds_its_transaction_as_new
        r21_pieces_go_together_again_behind_a_bad_item
        r21_what_a_writer_says_itself_ends_the_search_at_once
        r21_exactly_the_bad_items_are_set_aside_whatever_happens
        r21_an_item_is_tried_as_often_as_the_job_says
        r21_a_function_can_say_which_items_were_not_written
        r21_what_has_to_be_refused_is_not_tried
        r21_what_is_before_the_item_that_ends_the_step_is_saved
        r21_the_first_one_too_many_counts_whoever_says_so
        r21_an_error_of_the_function_itself_is_about_all_items
        r21_the_job_can_blame_an_item_for_any_error_of_the_database
        r21_an_error_that_says_nothing_about_the_data_is_not_blamed_on_items_with_single_results
        r21_no_use_to_go_on_counts_more_than_an_item_that_is_busy
        r21_an_error_of_another_job_is_not_blamed_on_an_item
    }
}
