//! What the engine does around the functions of a step for items: one that panics (R13, R14, R19, R21), a part that saves
//! nothing for too long (R15), and a reader that hears what is saved (R26). See docs/rules.md.

use batchwright::store::Cause;
use batchwright::{
    Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result, Source, Step,
    as_json, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde_json::Value;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::sleep;

/// Runs a job with the one step `load`.
async fn one_step(
    p: &Process,
    job: Job,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> Result<Report<()>, Error> {
    p.job(job, async |cx| {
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
    p.start(async |p| one_step(&p, Job::new("job", "1"), work).await)
        .await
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

// ----- panics -----

/// The panic of a function, which was an error first. A start that ends with that error lets the panic go on once it has noted
/// its end.
fn said(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().cloned();
    text.or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
        .unwrap_or_default()
}

/// Does the work in a start that has to end because of a panic. Returns what is known of it, as an error or as the panic itself.
async fn panics<T>(start: impl Future<Output = End<T>>) -> String {
    match AssertUnwindSafe(start).catch_unwind().await {
        Ok(End::Returned(Err(error))) => format!("{error:?}"),
        Ok(_) => panic!("the start did not end with an error"),
        Err(panic) => said(&*panic),
    }
}

/// The functions that a step for items can have, and where the panic happens.
const FUNCTIONS: [&str; 17] = [
    "describe",
    "settings",
    "open",
    "next",
    "saved",
    "keep_rejected",
    "map",
    "filter_map",
    "map_chunk",
    "write",
    "write_each",
    "send",
    "send_then",
    "send_each",
    "send_each_then",
    "send_one",
    "send_one_then",
];

/// Ten numbers, the first of them behind this one, and a function of theirs that panics as long as it should.
struct Panics<'a> {
    place: &'static str,
    left: &'a AtomicUsize,
    before: i64,
}

impl Panics<'_> {
    /// Panics if this is the function, and as often as it should.
    fn here(&self, place: &str) {
        let left = self.left.load(Relaxed);
        if self.place == place && left > 0 {
            self.left.store(left - 1, Relaxed);
            panic!("{place} is broken");
        }
    }
}

impl<'a> Source for &'a Panics<'a> {
    type Item = i64;
    type Position = i64;
    type Reader = PanicsReader<'a>;

    async fn describe(&self) -> Result<Value> {
        self.here("describe");
        Ok("panics".into())
    }

    fn settings(&self) -> Value {
        self.here("settings");
        Value::Null
    }

    async fn open(&self, after: Option<i64>) -> Result<PanicsReader<'a>> {
        self.here("open");
        Ok(PanicsReader {
            its: self,
            last: after.unwrap_or(self.before),
        })
    }
}

struct PanicsReader<'a> {
    its: &'a Panics<'a>,
    last: i64,
}

impl Reader for PanicsReader<'_> {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        if self.last == self.its.before + 5 {
            self.its.here("next");
        }
        self.last += 1;
        let n = self.last;
        Ok((n <= self.its.before + 10).then_some((Ok(n), n)))
    }

    async fn saved(&mut self, _: &i64) -> Result<()> {
        self.its.here("saved");
        Ok(())
    }
}

/// Loads or sends the numbers in chunks of 3. The function panics as soon as it gets the fifth one.
async fn load(p: &Process, step: Step<SimTx>, source: &Panics<'_>) -> Result<Counts, Error> {
    thread_local!(static KEEPS: Cell<bool> = const { Cell::new(false) });
    let here = |place: &str, items: &[i64]| {
        if items.contains(&(source.before + 5)) {
            source.here(place);
        }
    };
    KEEPS.set(source.place == "keep_rejected" && source.left.load(Relaxed) > 0);
    let items = step
        .read(source)
        .chunks(3)
        .at_once(2)
        .max_rejects(9)
        .tries(3);
    let items = items.keep_rejected(|n| {
        assert!(n % 10 != 5 || !KEEPS.get(), "keep_rejected is broken");
        as_json(n)
    });
    let items = items.map(async |n| {
        here("map", &[n]);
        Ok(n)
    });
    let items = items.filter_map(async |n| {
        here("filter_map", &[n]);
        Ok(Some(n))
    });
    let items = items.map_chunk(async |items| {
        here("map_chunk", &items);
        Ok(items.into_iter().map(Ok).collect())
    });
    let doubt = Doubt::Resend;
    let results = |items: &[i64]| items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>();
    let place = source.place;
    match place {
        "write_each" => {
            let write = async |tx: &mut SimTx, items: &[i64]| {
                insert(tx, items).await?;
                here(place, items);
                Ok(results(items))
            };
            items.write_each(write).await
        }
        "send" | "send_then" => {
            let send = async |items: &[i64], again| {
                p.deliver(items, again).await?;
                here("send", items);
                Ok(())
            };
            let then = async |tx: &mut SimTx, items: &[i64], _: Option<&()>| {
                insert(tx, items).await?;
                here("send_then", items);
                Ok(())
            };
            items.send_then(doubt, send, then).await
        }
        "send_each" | "send_each_then" => {
            let send = async |items: &[i64], again| {
                p.deliver(items, again).await?;
                here("send_each", items);
                Ok(results(items))
            };
            let then = async |tx: &mut SimTx, items: &[(i64, Option<()>)]| {
                let items: Vec<_> = items.iter().map(|(n, _)| *n).collect();
                insert(tx, &items).await?;
                here("send_each_then", &items);
                Ok(())
            };
            items.send_each_then(doubt, send, then).await
        }
        "send_one" | "send_one_then" => {
            let send = async |n: &i64, again| {
                p.deliver(&[*n], again).await?;
                here("send_one", &[*n]);
                Ok(())
            };
            let then = async |tx: &mut SimTx, items: &[(i64, Option<()>)]| {
                let items: Vec<_> = items.iter().map(|(n, _)| *n).collect();
                insert(tx, &items).await?;
                here("send_one_then", &items);
                Ok(())
            };
            items.send_one_then(doubt, send, then).await
        }
        _ => {
            let write = async |tx: &mut SimTx, items: &[i64]| {
                insert(tx, items).await?;
                here("write", items);
                Ok(())
            };
            items.write(write).await
        }
    }
}

/// Whatever function panics, the step fails once, with the text of the panic. No item is set aside for it, and nobody tries
/// again, although others may have up to three tries. What was done before is saved, and the next start goes on there. Every
/// item has its effect once.
#[tokio::test(start_paused = true)]
async fn r21_no_item_is_to_blame_for_a_panic() {
    for place in FUNCTIONS {
        let sim = Sim::new(1);
        let left = AtomicUsize::new(1);
        let source = Panics {
            place,
            left: &left,
            before: 0,
        };
        let work = async |p: Process| {
            one_step(&p, Job::new("job", "1"), async |step| {
                load(&p, step, &source).await
            })
            .await
        };
        let text = panics(sim.process("a").start(work)).await;
        assert!(
            text.contains(&format!("{place} is broken")),
            "{place}: {text}"
        );
        left.store(0, Relaxed);
        assert!(sim.rejects().is_empty(), "{place}: {:?}", sim.rejects());
        let saved = match place {
            "describe" | "settings" | "open" => None,
            "next" => Some(5),
            // These work on one item, and what is before it is ready. 4 was read already when 1 to 3 were saved.
            "map" | "filter_map" | "send_one" | "keep_rejected" | "saved" => Some(4),
            _ => Some(3),
        };
        let part = sim.parts()[0].clone();
        assert_eq!(part.position, saved.map(Value::from), "{place}");
        sim.process("b").start(work).await.completed();
        // With one call for each item 6 went out beside 5, and was noted before it.
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, (1..=10).collect::<Vec<_>>(), "{place}");
        assert!(
            sim.rows("rows").iter().all(|row| row.writes == 1),
            "{place}"
        );
        assert!(sim.rejects().is_empty(), "{place}");
    }
}

/// One part panics, and the others are finished. The next start does the rest.
#[tokio::test(start_paused = true)]
async fn r14_the_other_parts_are_finished_if_a_function_of_one_panics() {
    for place in FUNCTIONS {
        let sim = Sim::new(1);
        let (left, none) = (AtomicUsize::new(1), AtomicUsize::new(0));
        let sources = [(&none, 0), (&left, 10), (&none, 20)];
        let sources = sources.map(|(left, before)| Panics {
            place,
            left,
            before,
        });
        let work = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let parts = cx.step("load").parts(async || Ok(vec![0, 1, 2]));
                let each = async |part: Part<SimTx>, n: usize| {
                    load(&p, part.step("items"), &sources[n]).await?;
                    Ok(())
                };
                parts.each(1, each).await?;
                Ok(())
            })
            .await
        };
        let text = panics(sim.process("a").start(work)).await;
        assert!(
            text.contains(&format!("{place} is broken")),
            "{place}: {text}"
        );
        left.store(0, Relaxed);
        let done = |sim: &Sim| {
            let parts = sim.parts().into_iter().filter(|part| part.step == "load");
            parts.map(|part| part.done).collect::<Vec<_>>()
        };
        assert_eq!(done(&sim), [true, false, true], "{place}");
        sim.process("b").start(work).await.completed();
        assert_eq!(done(&sim), [true; 3], "{place}");
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, (1..=30).collect::<Vec<_>>(), "{place}");
        assert!(
            sim.rows("rows").iter().all(|row| row.writes == 1),
            "{place}"
        );
    }
}

/// The writer has committed its transaction itself before it panics. The database is asked about that, as after an error. So
/// the function is not called again for this part, and somebody hears why.
#[tokio::test(start_paused = true)]
async fn r20_a_writer_that_panics_behind_its_own_commit_is_not_called_again() {
    for commits in [true, false] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let work = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let load = async || {
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        calls.set(calls.get() + 1);
                        insert(tx, items).await?;
                        if commits && calls.get() == 1 {
                            tx.commit().await?;
                        }
                        assert!(calls.get() > 1, "a bug");
                        Ok(())
                    };
                    cx.step("load").read(records(1..=3)).write(write).await
                };
                // The job comes to the step once more.
                match load().await {
                    Ok(_) => Ok(()),
                    Err(_) => Ok(load().await.map(|_| ())?),
                }
            })
            .await
        };
        let end = AssertUnwindSafe(sim.process("a").start(work))
            .catch_unwind()
            .await;
        if commits {
            let text = match end {
                Ok(end) => format!("{:?}", end.error()),
                Err(panic) => said(&*panic),
            };
            assert!(
                text.contains("a bug") || text.contains("transaction"),
                "{text}"
            );
            assert_eq!(calls.get(), 1);
            // What it has committed itself stays, and nobody could prevent that.
            assert_eq!(sim.keys("rows"), [1, 2, 3]);
            assert_eq!(sim.parts()[0].position, None);
        } else {
            assert!(end.is_ok());
            assert_eq!(calls.get(), 2);
            assert!(sim.completed());
        }
    }
}

/// Five calls are under way, and the one of 3 panics. The others come to their end, and what they have got as an answer counts.
/// With `Record` the item is in doubt and recorded, because it may have arrived.
#[tokio::test(start_paused = true)]
async fn r23_an_item_whose_call_panics_may_have_arrived() {
    for (doubt, max) in [
        (Doubt::Resend, None),
        (Doubt::Record, None),
        (Doubt::Record, Some(5)),
    ] {
        let sim = Sim::new(1);
        let is_broken = Cell::new(true);
        let mail = async |p: Process| {
            one_step(&p, Job::new("job", "1"), async |step| {
                let items = step.read(records(1..=10)).at_once(5).max_rejects(5);
                let items = match max {
                    Some(max) => items.max_in_doubt(max),
                    None => items,
                };
                let send = async |n: &i64, again| {
                    p.deliver(&[*n], again).await?;
                    assert!(*n != 3 || !is_broken.get(), "a bug");
                    sleep(Duration::from_millis(50)).await;
                    Ok(())
                };
                items.send_one(doubt, send).await
            })
            .await
        };
        let text = panics(sim.process("a").start(mail)).await;
        assert!(text.contains("a bug"), "{text}");
        is_broken.set(false);
        sim.process("b").start(mail).await.completed();
        let sent = sim.sent().into_iter();
        let mut again: Vec<_> = sent
            .filter(|s| s.process == "b")
            .map(|s| (s.item, s.again))
            .collect();
        again.sort();
        let mut expected: Vec<_> = (6..=10).map(|n| (n, false)).collect();
        if doubt == Doubt::Resend {
            expected.insert(0, (3, true));
            assert!(sim.rejects().is_empty());
        } else {
            assert_eq!(rejects(&sim), [(3, "doubt")]);
            let reason = &sim.rejects()[0].reason;
            assert!(
                reason.contains("it may have been sent: the function panicked: a bug"),
                "{reason}"
            );
        }
        assert_eq!(again, expected, "{doubt:?}");
    }
}

// ----- a part that saves nothing (R15) -----

/// Nothing is saved for an hour, because each item takes 50 seconds, or because the writer does not come back. Whoever reads
/// the error learns how far the chunk was, and what to do about that.
#[tokio::test(start_paused = true)]
async fn r15_the_error_of_a_part_that_saves_nothing_says_what_to_do() {
    for (writes, ready) in [(false, 71), (true, 500)] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=900)).chunks(500);
            let items = items.map(async |n| {
                sleep(Duration::from_secs(if writes { 0 } else { 50 })).await;
                Ok(n)
            });
            let write = async |tx: &mut SimTx, _: &[i64]| {
                loop {
                    tx.get("rows", 1).await?;
                    sleep(Duration::from_secs(10)).await;
                }
            };
            items.write(write).await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Stalled, "{error:?}");
        let text = format!("{error:?}");
        for what in [
            "nothing was saved for 3600s, which is the `stall_limit`",
            &format!("{ready} of 500 items of its chunk were ready"),
            "`chunks`",
            "`or_after`",
        ] {
            assert!(text.contains(what), "{what}: {text}");
        }
    }
}

/// The service is busy now and then, but never for two minutes, so nobody gives up. After an hour the part has saved nothing,
/// and the last of these errors is the cause of that.
#[tokio::test(start_paused = true)]
async fn r15_the_last_error_that_passes_is_the_cause_of_a_part_that_saves_nothing() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=900)).chunks(500);
        let items = items.map(async |n| {
            sleep(Duration::from_secs(50)).await;
            calls.set(calls.get() + 1);
            match calls.get() % 2 {
                0 => Ok(n),
                _ => Err(passing(format!("the service was busy at {n}"))),
            }
        });
        items.write(insert).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error:?}");
    let text = format!("{error:?}");
    assert!(text.contains("the service was busy at"), "{text}");
    assert!(
        text.contains("of 500 items of its chunk were ready"),
        "{text}"
    );
}

// ----- a reader that hears what is saved (R26) -----

/// Numbers from 1 on, such as the messages of a queue. It keeps what its readers have done: `n` is the number that was given,
/// and `-n` is the one up to which all was said to be saved.
struct Heard {
    last: i64,
    log: Mutex<Vec<(usize, i64)>>,
    readers: AtomicUsize,
    /// What `saved` says to this number, so many times.
    fails: Option<(i64, Cause)>,
    left: AtomicUsize,
    /// How long that takes.
    takes: Duration,
}

impl Heard {
    fn new(last: i64) -> Self {
        Heard {
            last,
            log: Mutex::default(),
            readers: AtomicUsize::new(0),
            fails: None,
            left: AtomicUsize::new(0),
            takes: Duration::ZERO,
        }
    }

    fn failing(self, at: i64, cause: Cause, times: usize) -> Self {
        Heard {
            fails: Some((at, cause)),
            left: AtomicUsize::new(times),
            ..self
        }
    }

    fn log(&self) -> Vec<(usize, i64)> {
        self.log.lock().unwrap().clone()
    }

    /// What was said to be saved, in the order in which it was said.
    fn saved(&self) -> Vec<i64> {
        let log = self.log().into_iter().filter(|(_, n)| *n < 0);
        log.map(|(_, n)| -n).collect()
    }
}

impl<'a> Source for &'a Heard {
    type Item = i64;
    type Position = i64;
    type Reader = HeardReader<'a>;

    async fn describe(&self) -> Result<Value> {
        Ok("heard".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<HeardReader<'a>> {
        Ok(HeardReader {
            its: self,
            number: self.readers.fetch_add(1, Relaxed),
            last: after.unwrap_or(0),
        })
    }
}

struct HeardReader<'a> {
    its: &'a Heard,
    number: usize,
    last: i64,
}

impl Reader for HeardReader<'_> {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        if self.last == self.its.last {
            return Ok(None);
        }
        self.last += 1;
        self.its.log.lock().unwrap().push((self.number, self.last));
        Ok(Some((Ok(self.last), self.last)))
    }

    async fn saved(&mut self, position: &i64) -> Result<()> {
        self.its.log.lock().unwrap().push((self.number, -position));
        sleep(self.its.takes).await;
        let Some((at, cause)) = self.its.fails.filter(|(at, _)| at == position) else {
            return Ok(());
        };
        let left = self.its.left.load(Relaxed);
        if left == 0 {
            return Ok(());
        }
        self.its.left.store(left - 1, Relaxed);
        Err(match cause {
            Cause::Passing => passing(format!("the queue is away at {at}")),
            _ => format!("the queue does not know {at}").into(),
        })
    }
}

/// Each time something is saved the reader hears up to where, before it is asked for the next record. This is so for every
/// function that writes or sends, for the last chunk, and for each piece of a chunk in which a bad item is looked for.
#[tokio::test(start_paused = true)]
async fn r26_a_reader_hears_what_is_saved() {
    for way in ["write", "send", "send each", "send one"] {
        let (sim, source) = (Sim::new(1), Heard::new(7));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(&source).chunks(3);
            let doubt = Doubt::Record;
            match way {
                "write" => items.write(insert).await,
                "send" => items.send(doubt, async |_, _| Ok(())).await,
                "send one" => items.send_one(doubt, async |_, _| Ok(())).await,
                _ => {
                    let send = async |items: &[i64], _| {
                        Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>())
                    };
                    items.send_each(doubt, send).await
                }
            }
        });
        end.await.completed();
        // One record more is read before a chunk is saved, because it could have the same position as the last one.
        let expected = [1, 2, 3, 4, -3, 5, 6, 7, -6, -7].map(|n| (0, n));
        assert_eq!(source.log(), expected, "{way}");
    }

    let (sim, source) = (Sim::new(1), Heard::new(8));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(&source).with_position().max_rejects(1);
        let write = async |tx: &mut SimTx, items: &[(i64, i64)]| {
            if items.contains(&(6, 6)) {
                tx.fail(Cause::Data).await?;
            }
            Ok(())
        };
        items.write(write).await
    });
    end.await.completed();
    // 1 to 4, then 5, and the last two together with the record about 6.
    assert_eq!(source.saved(), [4, 5, 8]);
}

/// An error of this call is one of reading. If it passes, another reader begins behind what was read. If not, the step ends,
/// and what was saved stays.
#[tokio::test(start_paused = true)]
async fn r26_an_error_about_what_is_saved_is_one_of_reading() {
    for cause in [Cause::Passing, Cause::Other] {
        let (sim, source) = (Sim::new(1), Heard::new(7).failing(3, cause, 1));
        let load = async |p: Process| {
            start(p, async |step| {
                step.read(&source).chunks(3).write(insert).await
            })
            .await
        };
        let a = load(sim.process("a")).await;
        if cause == Cause::Passing {
            a.completed();
            assert_eq!(source.readers.load(Relaxed), 2);
            // 4 was read already, so the second one begins behind that.
            assert!(source.log().contains(&(1, 5)) && !source.log().contains(&(1, 4)));
        } else {
            let error = a.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Function, "{text}");
            assert!(
                text.contains("cannot take note of what is saved: the queue does not know 3"),
                "{text}"
            );
            assert_eq!(sim.parts()[0].position, Some(4.into()));
            load(sim.process("b")).await.completed();
        }
        assert_eq!(sim.keys("rows"), (1..=7).collect::<Vec<_>>());
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
        assert_eq!(source.saved().last(), Some(&7));
    }
}

/// After the last save the part is done, so nobody fails any more because of this call, and nobody waits for longer than a lease.
#[tokio::test(start_paused = true)]
async fn r26_an_error_about_the_last_save_ends_nothing() {
    for (cause, takes) in [
        (Cause::Other, 0),
        (Cause::Passing, 0),
        (Cause::Passing, 100_000),
    ] {
        let (sim, mut source) = (Sim::new(1), Heard::new(6).failing(6, cause, 99));
        source.takes = Duration::from_secs(if takes > 0 { 1000 } else { 0 });
        let load =
            async |p: Process| start(p, async |step| step.read(&source).write(insert).await).await;
        load(sim.process("a")).await.completed();
        assert!(
            sim.elapsed() < Duration::from_secs(31),
            "{:?}",
            sim.elapsed()
        );
        assert_eq!(source.saved(), [6]);
        assert_eq!(sim.keys("rows"), (1..=6).collect::<Vec<_>>());
    }
}

/// Whatever happens, a reader never hears of something that is not saved, and hears of all saves in their order.
#[test]
fn r26_a_reader_never_hears_of_what_is_not_saved() {
    let program = |p: Process| async move {
        let source = Heard::new(7).failing(5, Cause::Passing, 1);
        let busy = Cell::new(true);
        let sim = p.sim().clone();
        let ended = one_step(&p, Job::new("job", "1"), async |step| {
            let items = step.read(&source).chunks(2).at_once(2);
            let items = items.map(async |n| match n {
                4 if busy.replace(false) => Err(passing("busy")),
                n => Ok(n),
            });
            items.write(insert).await
        })
        .await;
        let saved = source.saved();
        assert!(saved.is_sorted(), "{saved:?}");
        let position = sim.parts().first().and_then(|part| part.position.clone());
        let position = position.and_then(|position| position.as_i64()).unwrap_or(0);
        assert!(
            saved.iter().all(|n| *n <= position),
            "{saved:?} and {position}"
        );
        ended
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), (1..=7).collect::<Vec<_>>());
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    });
    // A failover takes back what was saved, and the reader has heard of it before.
    let all = Fault::all().into_iter();
    let faults = all.filter(|fault| !matches!(fault, Fault::Failover(_)));
    explorer.faults(faults).pairs(300).run();
}

/// 3 is busy, so a second reader gets it once more. The first one stays where it is, and is the one that hears what is saved.
#[tokio::test(start_paused = true)]
async fn r26_the_reader_that_goes_on_hears_what_is_saved() {
    let (sim, source) = (Sim::new(1), Heard::new(8));
    let busy = RefCell::new(vec![3, 8]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(&source).chunks(4);
        let items = items.map(async |n| {
            let at = busy.borrow().iter().position(|m| *m == n);
            match at {
                Some(at) => {
                    busy.borrow_mut().remove(at);
                    Err(passing("busy"))
                }
                None => Ok(n),
            }
        });
        items.write(insert).await
    });
    end.await.completed();
    let saved: Vec<_> = source.log().into_iter().filter(|(_, n)| *n < 0).collect();
    // The first one was at the end of the source when 8 was busy, so the last one has taken its place.
    assert_eq!(saved, [(0, -4), (2, -8)]);
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! { "functions.rs":
        r21_no_item_is_to_blame_for_a_panic
        r26_a_reader_hears_what_is_saved
    }
}
