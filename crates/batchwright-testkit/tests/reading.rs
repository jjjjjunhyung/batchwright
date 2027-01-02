//! How a chunk comes about: what is read for it, which functions are called, and when something is tried again. R17, R19 and R26 of
//! docs/rules.md.

use batchwright::store::Cause;
use batchwright::{
    Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result, Source, Step,
    fatal, pages, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimError, SimTx};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;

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

/// The positions and the kinds of the items that were set aside.
fn rejects(sim: &Sim) -> Vec<(i64, &'static str)> {
    let rejects = sim.rejects().into_iter();
    let rejects = rejects.map(|r| (r.position.as_i64().unwrap(), r.kind));
    rejects.collect()
}

const fn millis(time: u64) -> Duration {
    Duration::from_millis(time)
}

// ----- R17 -----

/// One call in twenty takes 200 ms, and the others 5. Twenty of them work at the same time, and not only as long as the slow one
/// is not at the front. The items are written in the order of reading all the same.
#[tokio::test(start_paused = true)]
async fn r17_an_item_that_takes_long_does_not_hold_up_the_others() {
    let sim = Sim::new(1);
    let written = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=2000)).at_once(20);
        let items = items.map(async |n| {
            sleep(millis(if n % 20 == 0 { 200 } else { 5 })).await;
            Ok(n)
        });
        // Without a statement for each of them, which would take its time as well.
        let write = async |_: &mut SimTx, items: &[i64]| {
            written.borrow_mut().extend_from_slice(items);
            Ok(())
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(written.into_inner(), (1..=2000).collect::<Vec<_>>());
    assert!(
        sim.elapsed() < Duration::from_secs(3),
        "{:?}",
        sim.elapsed()
    );
}

/// Each item of a chunk takes another time, so they are done in any order. None of them is under way while the chunk is
/// written, and none of the next one is begun before that is saved.
#[tokio::test(start_paused = true)]
async fn r17_no_function_is_under_way_while_a_chunk_is_written() {
    for at_once in [1, 2, 5, 50] {
        let sim = Sim::new(1);
        let (busy, begun) = (Cell::new(0), Cell::new(0));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=40)).chunks(10).at_once(at_once);
            let items = items.map(async |n| {
                busy.set(busy.get() + 1);
                begun.set(begun.get() + 1);
                sleep(millis(n as u64 * 7919 % 50)).await;
                busy.set(busy.get() - 1);
                Ok(n)
            });
            let write = async |tx: &mut SimTx, items: &[i64]| {
                let last = items[items.len() - 1];
                assert_eq!((busy.get(), begun.get()), (0, last), "at {items:?}");
                insert(tx, items).await
            };
            items.write(write).await
        });
        end.await.completed();
        assert_eq!(sim.keys("rows"), (1..=40).collect::<Vec<_>>());
    }
}

/// The source gives a record only now and then. The functions do not wait for the rest of the chunk.
#[tokio::test(start_paused = true)]
async fn r17_functions_work_while_the_source_is_read() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let page = async |after: Option<i64>| {
            sleep(millis(100)).await;
            Ok((after.unwrap_or(0) + 1..=10).take(1).collect())
        };
        let items = step.read(pages("n", page, |n: &i64| *n));
        let items = items.map(async |n| {
            sleep(millis(100)).await;
            Ok(n)
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), (1..=10).collect::<Vec<_>>());
    // Eleven pages, and the last function goes on for as long as the last page.
    assert!(sim.elapsed() < millis(1300), "{:?}", sim.elapsed());
}

// ----- R19 -----

/// Numbers from 1 on in pages of a thousand, and how many pages were read.
struct Counted {
    last: i64,
    pages: AtomicUsize,
}

impl Counted {
    fn new(last: i64) -> Self {
        Counted {
            last,
            pages: AtomicUsize::new(0),
        }
    }

    fn source(&self) -> impl Source<Item = i64, Position = i64> {
        let page = async |after: Option<i64>| {
            self.pages.fetch_add(1, Relaxed);
            let rest = after.unwrap_or(0) + 1..=self.last;
            Ok(rest.take(1000).collect())
        };
        pages("n", page, |n: &i64| *n)
    }
}

/// One call in ten finds that the service is busy, and works the next time. The goal of the plan: 32 seconds and 30 queries at
/// most, where it was 47 seconds and 557 queries.
#[tokio::test(start_paused = true)]
async fn r19_items_that_were_busy_are_tried_again_together() {
    for tries in [None, Some(5)] {
        let sim = Sim::new(1);
        let (source, calls) = (Counted::new(10_000), RefCell::new(BTreeMap::new()));
        let written = RefCell::new(vec![]);
        let end = start(sim.process("a"), async |step| {
            let mut items = step.read(source.source()).at_once(20);
            if let Some(tries) = tries {
                items = items.tries(tries);
            }
            let items = items.map(async |n| {
                let call = *calls
                    .borrow_mut()
                    .entry(n)
                    .and_modify(|n| *n += 1)
                    .or_insert(1);
                sleep(millis(50)).await;
                match n % 10 == 0 && call == 1 {
                    true => Err(passing("busy")),
                    false => Ok(n),
                }
            });
            let write = async |_: &mut SimTx, items: &[i64]| {
                written.borrow_mut().extend_from_slice(items);
                Ok(())
            };
            items.write(write).await
        });
        end.await.completed();
        assert_eq!(written.into_inner(), (1..=10_000).collect::<Vec<_>>());
        let calls = calls.into_inner();
        assert!(
            calls
                .iter()
                .all(|(n, calls)| *calls == if n % 10 == 0 { 2 } else { 1 })
        );
        let (took, queries) = (sim.elapsed(), source.pages.load(Relaxed));
        assert!(took < Duration::from_secs(32), "{took:?}");
        assert!(queries <= 30, "{queries} queries");
    }
}

/// 3 is busy twice, and 5 once. The others are called all the same, each once, and only then those two together, and then the
/// last one.
#[tokio::test(start_paused = true)]
async fn r19_the_others_are_called_before_a_busy_one_is_tried_again() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=12)).chunks(8).at_once(3);
        let items = items.map(async |n| {
            calls.borrow_mut().push(n);
            let times = calls.borrow().iter().filter(|m| **m == n).count();
            sleep(millis(10)).await;
            match (n, times) {
                (3, 1 | 2) | (5, 1) => Err(passing("busy")),
                _ => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), (1..=12).collect::<Vec<_>>());
    let calls = calls.into_inner();
    assert_eq!(calls[..8], [1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(calls[8..], [3, 5, 3, 9, 10, 11, 12]);
}

/// The service is away for ten seconds. In each round it is asked once for each item that may be worked on at the same time. No
/// item has five tries in that time, so none is set aside.
#[tokio::test(start_paused = true)]
async fn r19_a_service_that_is_away_for_ten_seconds_costs_no_good_item() {
    for (at_once, sends) in [(1, false), (20, false), (1, true), (20, true)] {
        for first in [1, 777] {
            let sim = Sim::new(1);
            let (until, calls) = (Cell::new(None), Cell::new(0));
            let ask = async |n: i64| {
                sleep(millis(1)).await;
                if n == first && until.get().is_none() {
                    until.set(Some(sim.elapsed() + Duration::from_secs(10)));
                }
                let is_away = until.get().is_some_and(|until| sim.elapsed() < until);
                calls.set(calls.get() + usize::from(is_away));
                match is_away {
                    true => Err(passing(batchwright::not_sent("the service is away"))),
                    false => Ok(n),
                }
            };
            let end = start(sim.process("a"), async |step| {
                let items = step.read(records(1..=1000)).max_rejects(1000).tries(5);
                if sends {
                    let send = async |items: &[i64], _| {
                        let all = items.iter().map(|n| ask(*n));
                        Ok(futures_util::future::join_all(all).await)
                    };
                    return items.chunks(at_once).send_each(Doubt::Record, send).await;
                }
                items.at_once(at_once).map(ask).write(insert).await
            });
            end.await.completed();
            let text = format!("{at_once} at once, sends: {sends}, away from {first} on");
            assert!(rejects(&sim).is_empty(), "{text}: {:?}", rejects(&sim));
            assert_eq!(sim.parts()[0].counts.written, 1000, "{text}");
            // At 0, 0.2, 1 and 4.2 seconds. Until as many have failed as work at the same time, each that is done makes room for
            // another one. Some were under way when the service went away.
            let most = 4 * (2 * at_once - 1) + at_once;
            assert!(calls.get() <= most, "{text}: {} calls", calls.get());
        }
    }
}

/// How long the pauses are: each of them is as long as it should be, or a quarter longer at most.
fn are_the_pauses(tried: &[Duration], expected: &[u64], text: &str) {
    let pauses: Vec<_> = tried.windows(2).map(|t| t[1] - t[0]).collect();
    assert!(pauses.len() >= expected.len(), "{text}: {pauses:?}");
    for (pause, expected) in pauses.iter().zip(expected) {
        // The calls of the engine take some milliseconds as well.
        let range = millis(*expected)..=millis(expected + expected / 4 + 30);
        assert!(range.contains(pause), "{text}: {pauses:?}, not {expected}");
    }
}

/// Every function of a job is called again after the same pauses, and they can be set for the job and for the step. What the
/// database says passes does not wait as long.
#[tokio::test(start_paused = true)]
async fn r19_a_function_is_called_again_after_the_pauses_of_the_job_or_of_the_step() {
    type Set = Option<RangeInclusive<Duration>>;
    let of = |first, last| Some(millis(first)..=millis(last));
    let usual = vec![200, 800, 3200, 12_800, 30_000];
    let cases: [(Set, Set, Vec<u64>); 4] = [
        (None, None, usual),
        (of(1000, 9000), None, vec![1000, 4000, 9000, 9000]),
        (None, of(50, 50), vec![50, 50, 50]),
        (of(1000, 9000), of(10, 3_600_000), vec![10, 40, 160, 640]),
    ];
    for (of_job, of_step, expected) in cases {
        for way in [
            "map",
            "write",
            "run",
            "tx",
            "parts",
            "send",
            "send each",
            "then",
            "read",
        ] {
            for of_the_database in [false, true] {
                let sim = Sim::new(1);
                let tried = Mutex::new(vec![]);
                let busy = || {
                    tried.lock().unwrap().push(sim.elapsed());
                    match of_the_database {
                        true => SimError::new(Cause::Passing, "a deadlock").into(),
                        false => passing(batchwright::not_sent("busy")),
                    }
                };
                let work = async |cx: Cx<SimTx>| {
                    let mut step = cx.step("step");
                    if let Some(pauses) = of_step.clone() {
                        step = step.pauses(pauses);
                    }
                    let doubt = Doubt::Resend;
                    match way {
                        "map" => {
                            let items =
                                step.read(records([1])).map(async |_| Err::<i64, _>(busy()));
                            items.write(insert).await?;
                        }
                        "write" => {
                            let write = async |_: &mut SimTx, _: &[i64]| Err(busy());
                            step.read(records([1])).write(write).await?;
                        }
                        "run" => step.run(async |_| Err(busy())).await?,
                        "tx" => step.tx(async |_| Err(busy())).await?,
                        "parts" => {
                            let parts = step.parts(async || Err::<Vec<i64>, _>(busy()));
                            parts.each(1, async |_, _| Ok(())).await?;
                        }
                        "send" => {
                            let send = async |_: &[i64], _| Err::<(), _>(busy());
                            step.read(records([1])).send(doubt, send).await?;
                        }
                        "send each" => {
                            let send = async |_: &[i64], _| Ok(vec![Err::<(), _>(busy())]);
                            step.read(records([1])).send_each(doubt, send).await?;
                        }
                        "then" => {
                            let send = async |_: &[i64], _| Ok(());
                            let then = async |_: &mut SimTx, _: &[i64], _: Option<&()>| Err(busy());
                            step.read(records([1])).send_then(doubt, send, then).await?;
                        }
                        _ => {
                            let page = async |_: Option<i64>| Err::<Vec<i64>, _>(busy());
                            let items = step.read(pages("n", page, |n| *n));
                            items.write(insert).await?;
                        }
                    }
                    Ok(())
                };
                let program = async |p: Process| {
                    let mut job = Job::new("job", "1").patience(Duration::from_secs(300));
                    if let Some(pauses) = of_job.clone() {
                        job = job.pauses(pauses);
                    }
                    p.job(job, work).await
                };
                sim.process("a").start(program).await.error();
                let text = format!("{way}, {of_job:?}, {of_step:?}");
                let expected = match of_the_database {
                    true => &[10, 20, 40, 80, 160, 320, 640, 1280, 2560, 5000, 5000][..],
                    false => &expected,
                };
                are_the_pauses(&tried.lock().unwrap(), expected, &text);
            }
        }
    }
}

/// Fifty parts find the service busy at the same moment. They do not come back at the same moment.
#[tokio::test(start_paused = true)]
async fn r19_not_all_come_back_at_the_same_moment() {
    let sim = Sim::new(1);
    let tried = RefCell::new(vec![]);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("parts").parts(async || Ok((0..50).collect()));
        let each = async |part: Part<SimTx>, _: i64| {
            let calls = Cell::new(0);
            let ask = async |_| {
                calls.set(calls.get() + 1);
                match calls.get() {
                    1..=3 => Err(passing("busy")),
                    _ => {
                        tried.borrow_mut().push(sim.elapsed());
                        Ok(())
                    }
                }
            };
            Ok(part.run(ask).await?)
        };
        parts.each(50, each).await?;
        Ok(())
    };
    let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
    sim.process("a").start(program).await.completed();
    let (first, last) = (tried.borrow()[0], tried.borrow()[49]);
    // The third pause alone is between 3.2 and 4 seconds.
    assert!(last - first > millis(500), "from {first:?} to {last:?}");
}

#[tokio::test(start_paused = true)]
async fn r30_pauses_that_cannot_be_followed_are_refused() {
    let second = Duration::from_secs(1);
    let wrong = [
        Duration::ZERO..=second,
        second..=millis(999),
        second..=Duration::from_secs(3601),
    ];
    for pauses in wrong {
        for of_step in [false, true] {
            let sim = Sim::new(1);
            let program = async |p: Process| {
                let work = async |cx: Cx<SimTx>| {
                    let step = cx.step("step");
                    let step = if of_step {
                        step.pauses(pauses.clone())
                    } else {
                        step
                    };
                    step.run(async |_| Err::<(), _>("it is called".into()))
                        .await?;
                    Ok(())
                };
                let job = Job::new("job", "1");
                let job = if of_step {
                    job
                } else {
                    job.pauses(pauses.clone())
                };
                p.job(job, work).await
            };
            let error = sim.process("a").start(program).await.error();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{pauses:?}: {error:?}");
            assert!(format!("{error:?}").contains("`pauses`"), "{error:?}");
        }
    }
}

/// All pauses between the tries have to fit into the time that a part may go on without saving anything, or an item would never
/// have the last of them. With the usual settings a hundred fit.
#[tokio::test(start_paused = true)]
async fn r30_tries_that_do_not_fit_into_the_stall_limit_are_refused() {
    let hour = Duration::from_secs(3600);
    for (tries, limit, pauses, fits) in [
        (100, hour, None, true),
        (101, hour, None, false),
        (5, Duration::from_secs(22), None, true),
        (5, Duration::from_secs(21), None, false),
        (5, hour, Some(600..=3600), false),
        (1, Duration::from_secs(1), Some(600..=3600), true),
        (u32::MAX, hour, None, false),
    ] {
        for sends in [false, true] {
            let sim = Sim::new(1);
            let end = start(sim.process("a"), async |step| {
                let mut step = step.stall_limit(limit);
                if let Some(pauses) = pauses.clone() {
                    let (first, last) = pauses.into_inner();
                    step = step.pauses(Duration::from_secs(first)..=Duration::from_secs(last));
                }
                let items = step.read(records(1..=3)).tries(tries);
                if sends {
                    let send = async |items: &[i64], _| {
                        Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>())
                    };
                    return items.send_each(Doubt::Record, send).await;
                }
                items.map(async |n| Ok(n)).write(insert).await
            });
            if fits {
                end.await.completed();
                continue;
            }
            let error = end.await.error();
            let text = format!("{tries} in {limit:?}, sends: {sends}: {error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
            for word in ["`tries(", "`pauses`", "`stall_limit`"] {
                assert!(text.contains(word), "{text}");
            }
            assert!(sim.parts().is_empty(), "{text}");
        }
    }
}

/// Numbers from 1 on, and which reader has given which of them. The first readers cannot read some of them, with an error that passes.
struct Watched {
    last: i64,
    readers: AtomicUsize,
    read: Mutex<Vec<(usize, i64)>>,
    busy: &'static [i64],
    /// How many readers that are.
    times: usize,
}

impl Watched {
    fn new(last: i64) -> Self {
        Watched {
            last,
            readers: AtomicUsize::new(0),
            read: Mutex::default(),
            busy: &[],
            times: 0,
        }
    }

    /// The numbers that each reader has given.
    fn by_reader(&self) -> Vec<Vec<i64>> {
        let mut all = vec![vec![]; self.readers.load(Relaxed)];
        for (reader, n) in &*self.read.lock().unwrap() {
            all[*reader].push(*n);
        }
        all
    }
}

impl<'a> Source for &'a Watched {
    type Item = i64;
    type Position = i64;
    type Reader = WatchedReader<'a>;

    async fn describe(&self) -> Result<Value> {
        Ok("watched".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<WatchedReader<'a>> {
        Ok(WatchedReader {
            its: self,
            number: self.readers.fetch_add(1, Relaxed),
            next: after.unwrap_or(0) + 1,
        })
    }
}

struct WatchedReader<'a> {
    its: &'a Watched,
    number: usize,
    next: i64,
}

impl Reader for WatchedReader<'_> {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        let n = self.next;
        if n > self.its.last {
            return Ok(None);
        }
        self.next += 1;
        self.its.read.lock().unwrap().push((self.number, n));
        let is_busy = self.its.busy.contains(&n) && self.number < self.its.times;
        let item = if is_busy { Err(passing("busy")) } else { Ok(n) };
        Ok(Some((item, n)))
    }
}

/// Another reader gets the items once more that are gone because their functions have failed, from the first to the last of
/// them. The first reader goes on where it was. If that was the end already, the other one looks whether it still is.
#[tokio::test(start_paused = true)]
async fn r19_only_the_records_up_to_the_failed_ones_are_read_once_more() {
    let sim = Sim::new(1);
    let source = Watched::new(20);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(&source).chunks(10).at_once(5);
        let items = items.map(async |n| {
            calls.borrow_mut().push(n);
            let times = calls.borrow().iter().filter(|m| **m == n).count();
            sleep(millis(10)).await;
            match times == 1 && [3, 4, 7, 15].contains(&n) {
                true => Err(passing("busy")),
                false => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), (1..=20).collect::<Vec<_>>());
    let expected: [Vec<i64>; 3] = [1..=20, 3..=7, 15..=20].map(Iterator::collect);
    assert_eq!(source.by_reader(), expected);
}

/// A record cannot be read for a moment. It is read again after a pause like an item whose function has failed, also in a step
/// that has no function for its items. The others are not read for that, unless they are between two of these.
#[tokio::test(start_paused = true)]
async fn r19_a_record_that_cannot_be_read_for_a_moment_is_read_again() {
    for (way, readers) in [(0, 3), (1, 3), (2, 3), (3, 2)] {
        let sim = Sim::new(1);
        let mut source = Watched::new(20);
        (source.busy, source.times) = (&[3, 5, 20], readers - 1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(&source).chunks(10).max_rejects(3);
            match way {
                0 => items.write(insert).await,
                1 => items.at_once(3).map(async |n| Ok(n)).write(insert).await,
                2 => {
                    items
                        .map_chunk(async |all| Ok(all.into_iter().map(Ok).collect()))
                        .write(insert)
                        .await
                }
                // After two tries it is one that cannot be read.
                _ => items.tries(1).map(async |n| Ok(n)).write(insert).await,
            }
        });
        end.await.completed();
        let all: Vec<_> = (1..=20).collect();
        if way == 3 {
            assert_eq!(rejects(&sim), [(3, "read"), (5, "read"), (20, "read")]);
            assert_eq!(source.by_reader(), [all]);
            continue;
        }
        assert_eq!(sim.keys("rows"), all, "{way}");
        // 20 is the last one, so the third reader begins with the first chunk, and the fourth one with the second.
        let by_reader = source.by_reader();
        assert_eq!(by_reader[0], all, "{way}");
        assert_eq!(by_reader[1], [3, 4, 5], "{way}");
        assert_eq!(by_reader[2], [3, 4, 5], "{way}");
        assert!(
            by_reader[3..].iter().all(|read| *read == [20]),
            "{way}: {by_reader:?}"
        );
    }
}

/// The database is away for the functions of the items, or has to undo something again and again. That says nothing about an item, so
/// it is none of its tries.
#[tokio::test(start_paused = true)]
async fn r19_an_error_of_the_database_is_no_try_of_an_item() {
    for sends in [false, true] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let ask = async |n: i64| match n {
            2 if sim.elapsed() < Duration::from_secs(60) => {
                calls.set(calls.get() + 1);
                let away = SimError::new(Cause::Passing, "no connection");
                Err(batchwright::not_sent(away))
            }
            n => Ok(n),
        };
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(3).tries(3);
            if sends {
                let send = async |items: &[i64], _| {
                    let all = items.iter().map(|n| ask(*n));
                    Ok(futures_util::future::join_all(all).await)
                };
                return items.send_each(Doubt::Record, send).await;
            }
            items.map(ask).write(insert).await
        });
        end.await.completed();
        assert!(rejects(&sim).is_empty(), "{:?}", rejects(&sim));
        assert!(calls.get() > 3, "{}", calls.get());
    }
}

/// Five items are worked on at the same time, and 3 is the first that ends the step: it is a bad one and none may be set aside,
/// or it is no use to go on, or a step inside of the function has failed. Those that are under way come to their end, because
/// somebody may have to pay for them. None is begun after that, and what comes before 3 is saved.
#[tokio::test(start_paused = true)]
async fn r19_no_item_is_begun_behind_the_one_that_ends_the_step() {
    for why in [
        "a bad one",
        "one too many of all parts",
        "no use",
        "an error of a step",
    ] {
        let sim = Sim::new(1);
        let (begun, ended) = (RefCell::new(vec![]), RefCell::new(vec![]));
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let each = async |part: Part<SimTx>, _: i64| {
                    let items = part.read(records(1..=100)).chunks(50).at_once(5);
                    let items = items.map(async |n| {
                        begun.borrow_mut().push(n);
                        sleep(millis(if n == 3 { 10 } else { 50 })).await;
                        ended.borrow_mut().push(n);
                        match why {
                            _ if n != 3 => Ok(n),
                            "no use" => Err(fatal("the password is wrong")),
                            "an error of a step" => {
                                let step = cx.step("inner").before("files");
                                Ok(step.run(async |_| Err("it is broken".into())).await?)
                            }
                            _ => Err("it is a bad one".into()),
                        }
                    });
                    items.write(insert).await?;
                    Ok(())
                };
                let files = cx.step("files").parts(async || Ok(vec![1]));
                match why {
                    "one too many of all parts" => files.max_rejects(0).each(1, each).await?,
                    _ => files.each(1, each).await?,
                };
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = sim.process("a").start(program).await.error();
        assert_eq!(*begun.borrow(), [1, 2, 3, 4, 5], "{why}: {error:?}");
        assert_eq!(ended.borrow().len(), 5, "{why}: {error:?}");
        let says = match why {
            "an error of a step" => "step `inner` failed",
            _ => "the item at 3 failed",
        };
        assert!(format!("{error:?}").contains(says), "{error:?}");
        assert_eq!(sim.keys("rows"), [1, 2], "{why}: {error:?}");
    }
}

/// 2 is busy twice, and 3 is a bad one, which is known long before 2 is done. What is read before 3 is saved all the same, and
/// behind it nothing is begun.
#[tokio::test(start_paused = true)]
async fn r19_an_item_before_the_end_of_the_step_still_has_its_tries() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=20)).at_once(4).map(async |n| {
            calls.borrow_mut().push(n);
            let times = calls.borrow().iter().filter(|m| **m == n).count();
            sleep(millis(if n == 3 { 5 } else { 10 })).await;
            match (n, times) {
                (2, 1 | 2) => Err(passing("busy")),
                (3, _) => Err("3 is a bad one".into()),
                _ => Ok(n),
            }
        });
        items.write(insert).await
    });
    let error = end.await.error();
    assert!(error.to_string().contains("the item at 3"), "{error:?}");
    assert_eq!(*calls.borrow(), [1, 2, 3, 4, 2, 2]);
    assert_eq!(sim.keys("rows"), [1, 2]);
}

/// Some are busy, two are bad ones, and the source and the database fail at any moment.
#[test]
fn r19_every_item_has_one_end_whatever_happens_while_some_are_tried_again() {
    let program = async |p: Process| {
        let calls = RefCell::new(BTreeMap::<i64, u32>::new());
        one_step(&p, async |step| {
            let items = step.read(p.numbers(1..=12)).chunks(5).at_once(3);
            let items = items.max_rejects(2).tries(4).map(async |n| {
                let call = *calls
                    .borrow_mut()
                    .entry(n)
                    .and_modify(|n| *n += 1)
                    .or_insert(1);
                sleep(millis(n as u64 * 7 % 5)).await;
                match (n, call) {
                    (2 | 3 | 8, 1) | (3 | 12, 2) => Err(passing("busy")),
                    (4 | 11, _) => Err("a bad one".into()),
                    _ => Ok(n),
                }
            });
            items.write(insert).await
        })
        .await
    };
    let check = |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [1, 2, 3, 5, 6, 7, 8, 9, 10, 12]);
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
        assert_eq!(rejects(sim), [(4, "work"), (11, "work")]);
        let counts = sim.parts()[0].counts;
        assert_eq!((counts.read, counts.written, counts.rejected), (12, 10, 2));
    };
    Explorer::new(program, check).run();
    Explorer::new(program, check).processes(2).pairs(300).run();
}

// ----- R26 -----

/// Numbers, each with a position that somebody else has thought of.
#[derive(Clone)]
struct Placed {
    /// The numbers and their positions.
    all: Arc<[(i64, i64)]>,
    /// Whether it begins with the record at the position that it is given, and not behind it.
    begins_at: bool,
}

impl Placed {
    /// The numbers from 1 to `last`.
    fn new(last: i64, position: impl Fn(i64) -> i64) -> Self {
        Placed {
            all: (1..=last).map(|n| (n, position(n))).collect(),
            begins_at: false,
        }
    }
}

impl Source for Placed {
    type Item = i64;
    type Position = i64;
    type Reader = PlacedReader;

    async fn describe(&self) -> Result<Value> {
        Ok("placed".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<PlacedReader> {
        let is_there = |(_, at): &(i64, i64)| Some(*at) == after;
        let next = match self.begins_at {
            false => self.all.iter().rposition(is_there).map(|last| last + 1),
            true => self.all.iter().position(is_there),
        };
        Ok(PlacedReader {
            all: Arc::clone(&self.all),
            next: next.unwrap_or(0),
        })
    }
}

struct PlacedReader {
    all: Arc<[(i64, i64)]>,
    next: usize,
}

impl Reader for PlacedReader {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        let next = self.all.get(self.next);
        self.next += 1;
        Ok(next.map(|(n, at)| (Ok(*n), *at)))
    }
}

/// What can be done with the items.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Way {
    Write,
    Send(Doubt),
    SendEach(Doubt),
    SendOne(Doubt),
}

const WAYS: [Way; 7] = [
    Way::Write,
    Way::Send(Doubt::Resend),
    Way::Send(Doubt::Record),
    Way::SendEach(Doubt::Resend),
    Way::SendEach(Doubt::Record),
    Way::SendOne(Doubt::Resend),
    Way::SendOne(Doubt::Record),
];

impl Way {
    /// Does it with these items, in chunks of this size.
    async fn load<S: Source<Item = i64>>(
        self,
        p: &Process,
        step: Step<SimTx>,
        source: S,
        chunks: usize,
    ) -> Result<Counts, Error> {
        let items = step.read(source).chunks(chunks);
        match self {
            Way::Write => items.write(insert).await,
            Way::Send(doubt) => {
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                items.send(doubt, send).await
            }
            Way::SendEach(doubt) => {
                let send = async |items: &[i64], again| {
                    p.deliver(items, again).await?;
                    Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>())
                };
                items.send_each(doubt, send).await
            }
            Way::SendOne(doubt) => {
                let send = async |item: &i64, again| p.deliver(&[*item], again).await;
                items.send_one(doubt, send).await
            }
        }
    }

    /// What has become of the items so far.
    fn done(self, sim: &Sim) -> Vec<i64> {
        match self {
            Way::Write => sim.keys("rows"),
            _ => sim.sent().iter().map(|sent| sent.item).collect(),
        }
    }
}

/// The source of a service that gives ten rows on each page, and says which page a row is on. Whoever goes on after the first
/// row of a page passes over the others. Every start says so, and none of them saves anything.
#[tokio::test(start_paused = true)]
async fn r26_a_source_that_gives_the_same_position_twice_ends_every_start() {
    let source = Placed::new(40, |n| (n - 1) / 10);
    for way in WAYS {
        for chunks in [1, 2, 7, 10, 1000] {
            let sim = Sim::new(1);
            for name in ["a", "b", "c", "d"] {
                let p = sim.process(name);
                let load = async |step| way.load(&p, step, source.clone(), chunks).await;
                let error = start(p.clone(), load).await.error();
                let text = format!("{way:?}, chunks of {chunks}, {name}: {error:?}");
                assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
                let says = "step `load`: two records in a row have the position 0";
                assert!(text.contains(says), "{text}");
                assert!(way.done(&sim).is_empty(), "{text}");
                assert_eq!(sim.parts()[0].position, None, "{text}");
            }
        }
    }
}

/// Only one pair has the same position, at every place there is, also as the last record of one chunk and the first one of the
/// next. What is saved are the chunks in front of the one with the first of them.
#[tokio::test(start_paused = true)]
async fn r26_one_pair_with_the_same_position_ends_every_start_wherever_it_is() {
    for way in WAYS {
        for first in 1..=8 {
            let source = Placed::new(9, |n| if n > first { n - 1 } else { n });
            for chunks in 1..=5 {
                let sim = Sim::new(1);
                let saved = (first - 1) / chunks * chunks;
                for name in ["a", "b", "c"] {
                    let p = sim.process(name);
                    let load =
                        async |step| way.load(&p, step, source.clone(), chunks as usize).await;
                    let error = start(p.clone(), load).await.error();
                    let text = format!("{way:?}, {first}, chunks of {chunks}, {name}: {error:?}");
                    assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
                    let says = format!("two records in a row have the position {first}");
                    assert!(text.contains(&says), "{text}");
                    let expected: Vec<_> = (1..=saved).collect();
                    assert_eq!(way.done(&sim), expected, "{text}");
                }
            }
        }
    }
}

/// The source begins at the position that it gets, and not behind it. So a start that goes on after 3 would get that one once
/// more, and write it twice.
#[tokio::test(start_paused = true)]
async fn r26_a_source_that_gives_the_last_record_again_ends_every_start() {
    let mut source = Placed::new(9, |n| n);
    source.begins_at = true;
    for way in WAYS {
        let sim = Sim::new(1);
        // The second chunk is not saved any more. Sending has a note before each chunk.
        let (call, nth) = match way {
            Way::Write => ("begin", 2),
            _ => ("commit", 3),
        };
        let a = sim.process("a").on(call, nth, Fault::DieBefore);
        let load = async |p: Process| {
            one_step(&p, async |step| way.load(&p, step, source.clone(), 3).await).await
        };
        assert!(a.start(load).await.died());
        assert_eq!(way.done(&sim), [1, 2, 3], "{way:?}");
        for name in ["b", "c"] {
            let error = sim.process(name).start(load).await.error();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{way:?}: {error:?}");
            assert!(error.to_string().contains("the position 3"), "{error:?}");
            assert_eq!(way.done(&sim), [1, 2, 3], "{way:?}");
        }
    }
}

/// Three files, and the second one has a record twice. The others are written, by one process or by two, and every start names
/// the second.
#[tokio::test(start_paused = true)]
async fn r26_the_other_parts_are_done_if_one_gives_a_position_twice() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![0, 10, 20]));
            let each = async |part: Part<SimTx>, first: i64| {
                let source = Placed::new(5, |n| match (first, n) {
                    (10, 4) => 3,
                    (_, n) => n,
                });
                let items = part.read(source).chunks(2).map(async |n| {
                    sleep(Duration::from_millis(100)).await;
                    Ok(first + n)
                });
                items.write(insert).await?;
                Ok(())
            };
            files.each(2, each).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    for processes in [1, 2] {
        let sim = Sim::new(1);
        for start in 0..3 {
            let all = (0..processes).map(|n| {
                let p = sim.process(&format!("{start}{n}"));
                async move { p.start(program).await }
            });
            for end in futures_util::future::join_all(all).await {
                let error = end.error();
                assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
                assert!(format!("{error:?}").contains("part 1"), "{error:?}");
            }
            let mut rows = sim.keys("rows");
            rows.sort_unstable();
            assert_eq!(rows, [1, 2, 3, 4, 5, 11, 12, 21, 22, 23, 24, 25]);
        }
    }
}

/// Whatever else happens, no start gets past such a pair.
#[test]
fn r26_no_start_gets_past_a_position_that_comes_twice_whatever_happens() {
    let program = async |p: Process| {
        let source = Placed::new(9, |n| if n > 6 { n - 1 } else { n });
        one_step(&p, async |step| Way::Write.load(&p, step, source, 3).await).await
    };
    let check = |sim: &Sim, _: &Case| {
        let rows = sim.keys("rows");
        assert!([&[][..], &[1, 2, 3]].contains(&&rows[..]), "{rows:?}");
        assert!(!sim.completed());
    };
    Explorer::new(program, check).processes(2).fails().run();
}

/// A query for what is not done yet does not look at the key. The next page has other rows only once those of the last one are
/// saved, so nothing may be read behind a chunk before that.
#[tokio::test(start_paused = true)]
async fn r26_a_query_for_what_is_not_done_yet_comes_to_its_end() {
    for (page, chunks) in [(1, 1), (4, 4), (4, 2), (4, 1), (20, 1000)] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            one_step(&p, async |step| {
                let fetch = |_: Option<i64>| {
                    let done = sim.keys("rows");
                    let rows = (1..=20).filter(move |n| !done.contains(n));
                    std::future::ready(Ok(rows.take(page).collect::<Vec<_>>()))
                };
                let items = step.read(pages("id", fetch, |n| *n)).chunks(chunks);
                items.write(insert).await
            })
            .await
        };
        let a = sim.process("a").on("commit", 1, Fault::DieAfter);
        assert!(a.start(load).await.died());
        sim.process("b").start(load).await.completed();
        assert_eq!(sim.keys("rows"), (1..=20).collect::<Vec<_>>(), "{page}");
    }
}
