//! What the settings of a step do with its chunks and with bad items: `or_after` (R17), `at_least` (R28), the limits and
//! `keep_rejected` (R21), and what is refused (R30) of docs/rules.md.

use batchwright::store::Cause;
use batchwright::{
    Counts, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result, Source, Step,
    as_json, not_sent, pages, passing, raw,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::{records, records as numbers};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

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

/// The counts of the first part: read, written, rejected and in doubt.
fn counts(sim: &Sim) -> [u64; 4] {
    let counts = sim.parts()[0].counts;
    [
        counts.read,
        counts.written,
        counts.rejected,
        counts.in_doubt,
    ]
}

const fn millis(time: u64) -> Duration {
    Duration::from_millis(time)
}

const fn secs(time: u64) -> Duration {
    Duration::from_secs(time)
}

// ----- or_after (R17) -----

/// Numbers that come one after the other, each after a pause. It knows how often it was opened, and how often it was asked. With
/// `LETS_GO` it can be asked again for a number that nobody has waited for.
struct Slow<const LETS_GO: bool> {
    all: Vec<i64>,
    pause: fn(i64) -> Duration,
    opened: AtomicUsize,
}

impl<const LETS_GO: bool> Slow<LETS_GO> {
    fn new(all: impl IntoIterator<Item = i64>, pause: fn(i64) -> Duration) -> Self {
        Slow {
            all: all.into_iter().collect(),
            pause,
            opened: AtomicUsize::new(0),
        }
    }
}

impl<const LETS_GO: bool> Source for &Slow<LETS_GO> {
    type Item = i64;
    type Position = i64;
    type Reader = SlowReader;
    const LETS_GO: bool = LETS_GO;

    async fn describe(&self) -> Result<Value> {
        Ok("slow".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<SlowReader> {
        self.opened.fetch_add(1, Relaxed);
        Ok(SlowReader {
            rest: self
                .all
                .iter()
                .copied()
                .filter(|n| Some(*n) > after)
                .collect(),
            pause: self.pause,
            due: None,
        })
    }
}

struct SlowReader {
    rest: VecDeque<i64>,
    pause: fn(i64) -> Duration,
    /// When the next one is there.
    due: Option<Instant>,
}

impl Reader for SlowReader {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        let Some(n) = self.rest.front().copied() else {
            return Ok(None);
        };
        let pause = (self.pause)(n);
        sleep_until(*self.due.get_or_insert_with(|| Instant::now() + pause)).await;
        self.due = None;
        self.rest.pop_front();
        Ok(Some((Ok(n), n)))
    }
}

/// A record comes every second, and nobody wants to wait until there are a thousand of them. Returns how many items were
/// written together, and how often the source was opened.
async fn every_second<const LETS_GO: bool>() -> (Vec<usize>, usize) {
    let sim = Sim::new(1);
    let slow = Slow::<LETS_GO>::new(1..=20, |_| secs(1));
    let sizes = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(&slow).chunks(1000).or_after(millis(3500));
        let write = async |tx: &mut SimTx, items: &[i64]| {
            sizes.borrow_mut().push(items.len());
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), (1..=20).collect::<Vec<_>>());
    (sizes.into_inner(), slow.opened.load(Relaxed))
}

/// The record on which the source works when the time is over comes along, unless the source can be asked for it again.
#[tokio::test(start_paused = true)]
async fn r17_a_chunk_ends_after_its_time_with_what_was_read() {
    assert_eq!(every_second::<true>().await, (vec![4; 5], 1));
    assert_eq!(every_second::<false>().await, (vec![5; 4], 1));
}

/// 3 takes ten seconds. The time of the chunk ends meanwhile, so no other function begins, and the chunk waits for this one.
/// What the others have made goes along with it, and none is called twice.
#[tokio::test(start_paused = true)]
async fn r17_a_function_that_is_under_way_comes_to_its_end() {
    let sim = Sim::new(1);
    let (written, begun) = (RefCell::new(vec![]), RefCell::new(vec![]));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=100)).at_once(4).or_after(secs(1));
        let items = items.map(async |n| {
            begun.borrow_mut().push((sim.elapsed(), n));
            sleep(if n == 3 { secs(10) } else { millis(100) }).await;
            Ok(n)
        });
        let write = async |_: &mut SimTx, items: &[i64]| {
            written.borrow_mut().push((sim.elapsed(), items.to_vec()));
            Ok(())
        };
        items.write(write).await
    });
    end.await.completed();
    let (written, begun) = (written.into_inner(), begun.into_inner());
    let (at, first) = &written[0];
    assert!((secs(10)..millis(10_200)).contains(at), "{at:?}");
    assert!((28..=34).contains(&first.len()), "{first:?}");
    let late = begun
        .iter()
        .filter(|(at, _)| (millis(1100)..secs(10)).contains(at));
    assert_eq!(late.count(), 0, "{begun:?}");
    let all: Vec<_> = written.into_iter().flat_map(|(_, items)| items).collect();
    assert_eq!(all, (1..=100).collect::<Vec<_>>());
    assert_eq!(begun.len(), 100);
}

/// 3 is busy for four seconds. After its time the chunk is what is ready in front of it, and nobody waits for the end of a
/// pause in which nothing can get ready. 3 is the first one of the next chunk, and has all its tries. What is ready behind it
/// is not worked on again.
#[tokio::test(start_paused = true)]
async fn r17_what_is_ready_behind_one_that_is_not_waits_for_the_next_chunk() {
    for tries in [None, Some(5)] {
        let sim = Sim::new(1);
        let (written, calls) = (RefCell::new(vec![]), RefCell::new(BTreeMap::new()));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=20)).at_once(4).or_after(millis(700));
            let items = match tries {
                Some(tries) => items.tries(tries),
                None => items,
            };
            let items = items.map(async |n| {
                *calls.borrow_mut().entry(n).or_insert(0) += 1;
                sleep(millis(5)).await;
                match n == 3 && sim.elapsed() < secs(4) {
                    true => Err(passing("busy")),
                    false => Ok(n),
                }
            });
            let write = async |_: &mut SimTx, items: &[i64]| {
                written.borrow_mut().push((sim.elapsed(), items.to_vec()));
                Ok(())
            };
            items.write(write).await
        });
        end.await.completed();
        let written = written.into_inner();
        assert_eq!(written.len(), 2, "{written:?}");
        assert!(written[0].0 < millis(700), "{written:?}");
        assert_eq!(written[0].1, [1, 2]);
        assert_eq!(written[1].1, (3..=20).collect::<Vec<_>>());
        // It is asked at once and after 0.2, 0.8 and 3.2 seconds, or a little more.
        let calls = calls.into_inner();
        assert_eq!(calls.len(), 20);
        assert!(
            calls
                .iter()
                .all(|(n, calls)| *calls == if *n == 3 { 4 } else { 1 }),
            "{calls:?}"
        );
    }
}

/// The time is about the chunk before it goes out. Each of these calls takes five seconds, and nothing is in doubt because of that.
#[tokio::test(start_paused = true)]
async fn r17_the_answer_to_something_that_was_sent_is_waited_for() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=10)).at_once(5).or_after(millis(100));
        let send = async |_: &i64, _| {
            calls.set(calls.get() + 1);
            sleep(secs(5)).await;
            Ok(())
        };
        items.send_one(Doubt::Record, send).await
    });
    end.await.completed();
    assert_eq!((calls.get(), counts(&sim)), (10, [10, 10, 0, 0]));
}

/// The time of the chunks is as long as a few calls of the database, so they end anywhere. 4 is busy once in every start, and 6
/// is a bad one. Each of the others is written once all the same, in the order of reading, whatever happens.
#[test]
fn r17_every_item_is_written_once_if_chunks_end_after_their_time() {
    for time in [1, 5, 20] {
        let program = move |p: Process| async move {
            let busy = Cell::new(true);
            one_step(&p, async |step| {
                let items = step.read(p.numbers(1..=12)).chunks(5).at_once(3);
                let items = items.or_after(millis(time)).max_rejects(1);
                let items = items.map(async |n| {
                    sleep(millis(n as u64 % 3 * 4)).await;
                    match n {
                        4 if busy.replace(false) => Err(passing("busy")),
                        6 => Err("bad")?,
                        n => Ok(n),
                    }
                });
                items.write(insert).await
            })
            .await
        };
        let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
            let mut rows = sim.rows("rows");
            assert!(rows.iter().all(|row| row.writes == 1));
            rows.sort_by_key(|row| row.key);
            assert!(rows.is_sorted_by_key(|row| row.commit));
            let keys: Vec<_> = rows.iter().map(|row| row.key).collect();
            assert_eq!(keys, [1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12]);
            assert_eq!(rejects(sim), [(6, "work")]);
            assert_eq!(counts(sim), [12, 11, 1, 0]);
        });
        explorer.pairs(300).run();
    }
}

// ----- at_least (R28) -----

/// One record is missing, and one cannot be read. Nothing is done with the others, and nothing is saved. The next start finds
/// the whole input. If the first chunk cannot show that there are enough, they are counted before.
#[tokio::test(start_paused = true)]
async fn r28_an_input_with_too_few_records_leaves_nothing_behind() {
    for (least, chunks) in [(1, 1000), (5, 1000), (5, 6), (5, 5), (5, 4), (5, 1)] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let load = async |p: Process, records: i64| {
            start(p, async |step| {
                let items = numbers(1..=records).broken([2]);
                let items = step.read(items).chunks(chunks).at_least(least).at_once(2);
                let items = items.max_rejects(1).map(async |n| {
                    calls.set(calls.get() + 1);
                    Ok(n)
                });
                items.write(insert).await
            })
            .await
        };
        let all = least as i64;
        let text = format!("{least} in chunks of {chunks}");
        for name in ["a", "b"] {
            let error = load(sim.process(name), all - 1).await.error();
            assert_eq!(error.kind(), ErrorKind::Function, "{text}: {error:?}");
            let what = format!(
                "the source has {} records, and it has to have {least} at least",
                all - 1
            );
            assert!(format!("{error:?}").contains(&what), "{text}: {error:?}");
            let part = sim.parts()[0].clone();
            assert_eq!(
                (part.seq, part.position, part.source),
                (0, None, None),
                "{text}"
            );
            assert_eq!(
                (calls.get(), sim.rows("rows").len(), sim.rejects().len()),
                (0, 0, 0),
                "{text}"
            );
        }
        load(sim.process("c"), all).await.completed();
        let good: Vec<_> = (1..=all).filter(|n| *n != 2).collect();
        assert_eq!(sim.keys("rows"), good, "{text}");
        assert_eq!(calls.get(), good.len(), "{text}");
    }
}

/// The first start dies behind the first chunk of two. The input has fewer records by then than it should, but the part is
/// bound to what it has read, and comes to the end of that.
#[tokio::test(start_paused = true)]
async fn r28_nobody_asks_for_the_number_of_records_once_something_was_saved() {
    let sim = Sim::new(1);
    let load = async |p: Process, records: i64| {
        start(p, async |step| {
            let items = step.read(numbers(1..=records));
            items.chunks(2).at_least(5).write(insert).await
        })
        .await
    };
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(load(a, 6).await.died());
    assert_eq!(sim.parts()[0].position, Some(2.into()));
    load(sim.process("b"), 4).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4]);
}

/// The second part has one record, and each has to have two. The first one is done all the same.
#[tokio::test(start_paused = true)]
async fn r28_each_part_has_to_have_enough_records() {
    let sim = Sim::new(1);
    let last = Cell::new(10);
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let parts = cx.step("load").parts(async || Ok(vec![1, 10]));
            let each = async |part: Part<SimTx>, first: i64| {
                let last = if first == 1 { 3 } else { last.get() };
                part.read(records(first..=last))
                    .at_least(2)
                    .write(insert)
                    .await?;
                Ok(())
            };
            parts.each(2, each).await?;
            Ok(())
        })
        .await
    };
    let error = sim.process("a").start(load).await.error();
    assert!(
        format!("{error:?}").contains("part 1: the source has 1 records"),
        "{error:?}"
    );
    assert_eq!(sim.keys("rows"), [1, 2, 3]);
    last.set(11);
    sim.process("b").start(load).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 10, 11]);
    assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
}

/// Somebody writes the input anew while it is read, and the reader comes to its end before there are enough records. That does not say how
/// many the new one has.
#[tokio::test(start_paused = true)]
async fn r28_an_input_that_is_replaced_while_it_is_counted_is_no_short_one() {
    /// Three numbers, and another input once they were read for the first time.
    struct Replaced(AtomicUsize);
    struct ReplacedReader<'a>(&'a Replaced, i64);
    impl<'a> Source for &'a Replaced {
        type Item = i64;
        type Position = i64;
        type Reader = ReplacedReader<'a>;
        async fn describe(&self) -> Result<Value> {
            Ok(self.0.load(Relaxed).into())
        }
        async fn open(&self, after: Option<i64>) -> Result<ReplacedReader<'a>> {
            Ok(ReplacedReader(self, after.unwrap_or(0)))
        }
    }
    impl Reader for ReplacedReader<'_> {
        type Item = i64;
        type Position = i64;
        async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
            let version = self.0.0.load(Relaxed);
            let last = if version == 0 { 3 } else { 6 };
            if self.1 == last {
                self.0.0.store(1, Relaxed);
                return Ok(None);
            }
            self.1 += 1;
            Ok(Some((Ok(self.1), self.1)))
        }
    }
    for chunks in [1000, 2] {
        let (sim, source) = (Sim::new(1), Replaced(AtomicUsize::new(0)));
        let load = async |p: Process| {
            start(p, async |step| {
                let items = step.read(&source).chunks(chunks).at_least(5);
                items.write(insert).await
            })
            .await
        };
        let error = load(sim.process("a")).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        assert_eq!((sim.parts()[0].seq, sim.keys("rows")), (0, vec![]));
        load(sim.process("b")).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6]);
    }
}

/// Such a query gives its next page only once the one before it is saved, and nothing is to be saved before there are enough records.
#[tokio::test(start_paused = true)]
async fn r28_a_query_for_what_is_not_done_yet_is_only_counted_up_to_its_first_page() {
    for chunks in [1000, 2] {
        for (least, is_fine) in [(3, true), (4, false)] {
            let sim = Sim::new(1);
            let (table, calls) = (sim.clone(), Cell::new(0));
            let end = start(sim.process("a"), async |step| {
                let open = move |_: Option<i64>| {
                    let done = table.keys("rows");
                    async move { Ok((1..=7).filter(|n| !done.contains(n)).take(3).collect()) }
                };
                let items = step.read(pages("n", open, |n: &i64| *n));
                let items = items.chunks(chunks).at_least(least).map(async |n| {
                    calls.set(calls.get() + 1);
                    Ok(n)
                });
                items.write(insert).await
            });
            if is_fine {
                end.await.completed();
                assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
                continue;
            }
            let error = end.await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
            assert!(text.contains("has 4 records (`at_least`)"), "{text}");
            assert!(text.contains("gives 3 of them"), "{text}");
            assert_eq!((calls.get(), sim.parts()[0].seq), (0, 0));
        }
    }
}

/// Numbers whose source fails behind some of them, for so many times.
struct Failing {
    all: std::ops::RangeInclusive<i64>,
    behind: i64,
    cause: Cause,
    left: AtomicUsize,
}

impl<'a> Source for &'a Failing {
    type Item = i64;
    type Position = i64;
    type Reader = FailingReader<'a>;

    async fn describe(&self) -> Result<Value> {
        Ok("failing".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<FailingReader<'a>> {
        let last = after.unwrap_or(self.all.start() - 1);
        Ok(FailingReader { source: self, last })
    }
}

struct FailingReader<'a> {
    source: &'a Failing,
    last: i64,
}

impl Reader for FailingReader<'_> {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        let Failing {
            all,
            behind,
            cause,
            left,
        } = self.source;
        if self.last == *behind && left.load(Relaxed) > 0 {
            left.fetch_sub(1, Relaxed);
            return Err(match cause {
                Cause::Passing => passing("the source is away"),
                _ => "the source is broken".into(),
            });
        }
        let next = self.last + 1;
        if next > *all.end() {
            return Ok(None);
        }
        self.last = next;
        Ok(Some((Ok(next), next)))
    }
}

/// The source fails behind the third record, and five have to be there. As long as nobody knows that, nothing is saved. If the
/// error passes, the source is read again in the same start.
#[tokio::test(start_paused = true)]
async fn r28_a_source_that_fails_before_there_are_enough_records_saves_nothing() {
    for chunks in [1000, 2] {
        for cause in [Cause::Other, Cause::Passing] {
            let sim = Sim::new(1);
            let source = Failing {
                all: 1..=7,
                behind: 3,
                cause,
                left: AtomicUsize::new(1),
            };
            let calls = Cell::new(0);
            let load = async |p: Process| {
                start(p, async |step| {
                    let items = step.read(&source).chunks(chunks).at_least(5);
                    let items = items.map(async |n| {
                        calls.set(calls.get() + 1);
                        Ok(n)
                    });
                    items.write(insert).await
                })
                .await
            };
            let a = load(sim.process("a")).await;
            if cause == Cause::Other {
                let error = a.error();
                assert!(
                    format!("{error:?}").contains("the source is broken"),
                    "{error:?}"
                );
                assert_eq!((calls.get(), sim.parts()[0].seq), (0, 0));
                load(sim.process("b")).await.completed();
            } else {
                a.completed();
            }
            assert_eq!((calls.get(), sim.keys("rows")), (7, (1..=7).collect()));
        }
    }
}

/// Whatever happens, an input with too few records has no effect at all, and one with enough of them is loaded once.
#[test]
fn r28_an_input_is_loaded_as_a_whole_or_not_at_all() {
    for (last, chunks) in [(4, 2), (4, 9), (7, 2), (7, 9)] {
        let program = move |p: Process| async move {
            one_step(&p, async |step| {
                let items = step.read(p.numbers(1..=last)).chunks(chunks);
                items.at_least(5).write(insert).await
            })
            .await
        };
        let explorer = Explorer::new(program, move |sim: &Sim, _: &Case| {
            let expected: Vec<_> = if last < 5 {
                vec![]
            } else {
                (1..=last).collect()
            };
            assert_eq!(sim.keys("rows"), expected);
            assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
            if last < 5 {
                assert!(sim.parts().iter().all(|part| part.seq == 0));
            }
        });
        let explorer = explorer.pairs(200);
        match last < 5 {
            true => explorer.fails().run(),
            false => explorer.run(),
        };
    }
}

// ----- the limits (R21) -----

/// How an item shows that it is a bad one.
const KINDS: [&str; 5] = ["read", "work", "write", "send", "send one"];

/// Loads 1 to `last`, and these items are bad. Each start may set aside so many.
struct Load<'a> {
    kind: &'static str,
    last: i64,
    bad: &'a [i64],
    chunks: usize,
    max_rejects: Option<u64>,
    share: Option<(f64, u64)>,
}

impl Load<'_> {
    async fn run(&self, p: Process) -> Result<Report<()>, Error> {
        let is_bad = |kind: &str, n: &i64| self.kind == kind && self.bad.contains(n);
        one_step(&p, async |step| {
            let broken = if self.kind == "read" { self.bad } else { &[] };
            let items = records(1..=self.last).broken(broken.iter().copied());
            let mut items = step.read(items).chunks(self.chunks);
            if let Some(max_rejects) = self.max_rejects {
                items = items.max_rejects(max_rejects);
            }
            if let Some((share, from)) = self.share {
                items = items.max_reject_share(share, from);
            }
            let items = items.map(async |n| match is_bad("work", &n) {
                true => Err("bad")?,
                false => Ok(n),
            });
            let result = |kind: &str, n: &i64| match is_bad(kind, n) {
                true => Err(not_sent("no address")),
                false => Ok(()),
            };
            match self.kind {
                "send" => {
                    let send = async |items: &[i64], _| {
                        Ok(items.iter().map(|n| result("send", n)).collect::<Vec<_>>())
                    };
                    items.send_each(Doubt::Resend, send).await
                }
                "send one" => {
                    let send = async |n: &i64, _| result("send one", n);
                    items.send_one(Doubt::Resend, send).await
                }
                _ => {
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        if items.iter().any(|n| is_bad("write", n)) {
                            tx.fail(Cause::Data).await?;
                        }
                        Ok(())
                    };
                    items.write(write).await
                }
            }
        })
        .await
    }

    async fn start(&self, p: Process) -> End<Report<()>> {
        p.start(async |p| self.run(p).await).await
    }
}

/// The numbers from 1 to 29.
const FIRST: [i64; 29] = {
    let (mut all, mut at) = ([0; 29], 0);
    while at < all.len() {
        all[at] = at as i64 + 1;
        at += 1;
    }
    all
};

/// The step ends in front of the record with which too many would be set aside. That is asked at the first number of the
/// setting, at each bad record behind it, and at the end. Every start ends at the same record, however large the chunks are and
/// whoever finds the bad ones.
#[tokio::test(start_paused = true)]
async fn r21_no_more_than_a_share_of_the_records_is_set_aside() {
    // The bad ones, the last record, the share and its first number. Then how many records are saved, or nothing if it is all of them.
    type Input = (&'static [i64], i64, (f64, u64), Option<i64>);
    let all: [Input; 14] = [
        // So many of a hundred is not more than the share.
        (&[5], 100, (0.01, 100), None),
        (&[5, 50], 100, (0.01, 100), Some(99)),
        // At the first number nobody has to be bad for that, and what is behind it does not matter.
        (&[5, 50, 150], 200, (0.01, 100), Some(99)),
        (&[50, 150, 160], 200, (0.01, 100), Some(149)),
        (&[50, 200], 200, (0.01, 100), None),
        (&[50, 199], 200, (0.01, 100), Some(198)),
        // The part has fewer records than the first number, so it is asked at the end.
        (&[3], 10, (0.05, 100), Some(9)),
        (&[10], 10, (0.05, 100), Some(9)),
        (&[3], 10, (0.1, 100), None),
        (&[1], 1, (0.5, 100), Some(0)),
        (&[1], 1, (1.0, 1), None),
        (&[2], 4, (0.25, 1), Some(1)),
        (&[4], 4, (0.25, 0), None),
        // 0.58 of 50 is a little less than 29 if it is multiplied.
        (&FIRST, 50, (0.58, 50), None),
    ];
    for (bad, last, share, saved) in all {
        for (kind, chunks) in KINDS
            .into_iter()
            .flat_map(|kind| [1, 3, 7, 1000].map(|n| (kind, n)))
        {
            let sim = Sim::new(1);
            let text = format!("{bad:?} of {last} with {share:?}, {kind} in chunks of {chunks}");

            let load = Load {
                kind,
                last,
                bad,
                chunks,
                max_rejects: None,
                share: Some(share),
            };
            if let Some(saved) = saved {
                for name in ["a", "b"] {
                    let error = load.start(sim.process(name)).await.error();
                    assert_eq!(error.kind(), ErrorKind::Function, "{text}: {error:?}");
                    assert!(
                        format!("{error:?}").contains(&format!("the share of {} ", share.0)),
                        "{text}: {error:?}"
                    );
                    let part = sim.parts()[0].clone();
                    let position = (saved > 0).then(|| Value::from(saved));
                    assert_eq!((part.position, part.done), (position, false), "{text}");
                    let aside = bad.iter().filter(|n| **n <= saved).count();
                    assert_eq!(rejects(&sim).len(), aside, "{text}");
                    // With one call for all of them, those behind this record went out as well. So did the last one, if only
                    // the end shows that there are too many.
                    let goes_out = kind == "send" || kind == "send one" && last as u64 <= share.1;
                    let read = counts(&sim)[0] as i64;
                    assert!(read == saved || goes_out && read > saved, "{text}: {read}");
                }
            }
            let load = Load {
                share: saved.map_or(Some(share), |_| Some((1.0, 1))),
                ..load
            };
            load.start(sim.process("c")).await.completed();
            let set_aside: Vec<_> = rejects(&sim).into_iter().map(|(n, _)| n).collect();
            assert_eq!(set_aside, bad, "{text}");
            let (read, aside) = (last as u64, bad.len() as u64);
            assert_eq!(counts(&sim), [read, read - aside, aside, 0], "{text}");
        }
    }
}

/// Whatever happens, the limits count over all starts, and each item that is set aside has its text. With a share of a quarter
/// the first two bad ones are fine, and with a third one every start ends in front of it. Then nothing behind that is ever
/// saved.
#[test]
fn r21_every_start_ends_at_the_same_item_whatever_happens() {
    for (bad, ends) in [(vec![4, 9], false), (vec![4, 7], true)] {
        for (chunks, writes) in [(2, true), (5, true), (5, false)] {
            let all = bad.clone();
            let program = move |p: Process| {
                let bad = all.clone();
                async move {
                    one_step(&p, async |step| {
                        let items = step.read(p.numbers(1..=10)).chunks(chunks);
                        let items = items.max_reject_share(0.25, 4).keep_rejected(as_json);
                        if writes {
                            let write = async |tx: &mut SimTx, items: &[i64]| {
                                if items.iter().any(|n| bad.contains(n)) {
                                    tx.fail(Cause::Data).await?;
                                }
                                insert(tx, items).await
                            };
                            return items.write(write).await;
                        }
                        let items = items.map(async |n| match bad.contains(&n) {
                            true => Err("bad")?,
                            false => Ok(n),
                        });
                        items.write(insert).await
                    })
                    .await
                }
            };
            let bad = bad.clone();
            let explorer = Explorer::new(program, move |sim: &Sim, _: &Case| {
                // 2 of 7 would be more than a quarter.
                let last = if ends { 6 } else { 10 };
                let good: Vec<_> = (1..=last).filter(|n| !bad.contains(n)).collect();
                assert_eq!(sim.keys("rows"), good);
                assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
                let aside = texts(sim);
                let expected = bad.iter().filter(|n| **n <= last);
                let expected = expected.map(|n| (*n as u64, Some(n.to_string())));
                assert_eq!(aside, expected.collect());
                assert_eq!(sim.parts()[0].position, Some(last.into()));
                assert_eq!(sim.parts()[0].done, !ends);
            });
            let explorer = explorer.pairs(150);
            match ends {
                true => explorer.fails().run(),
                false => explorer.run(),
            };
        }
    }
}

/// Both limits hold, and whichever is reached first ends the step.
#[tokio::test(start_paused = true)]
async fn r21_the_share_and_the_number_hold_together() {
    for (max_rejects, share, saved, what) in [
        (
            Some(2),
            (1.0, 1),
            29,
            "and 2 were set aside before, which is the limit",
        ),
        (
            Some(9),
            (0.1, 10),
            9,
            "2 of 10 records would be set aside with it",
        ),
        (None, (1.0, 1), 50, ""),
    ] {
        for kind in KINDS {
            let sim = Sim::new(1);
            let load = Load {
                kind,
                last: 50,
                bad: &[5, 10, 30, 40],
                chunks: 20,
                max_rejects,
                share: Some(share),
            };
            let end = load.start(sim.process("a")).await;
            if what.is_empty() {
                end.completed();
            } else {
                let error = end.error();
                assert!(format!("{error:?}").contains(what), "{kind}: {error:?}");
            }
            assert_eq!(sim.parts()[0].position, Some(saved.into()), "{kind}");
        }
    }
}

/// The limit of all parts together is enough. Without one of its own a part can use all of it.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_of_all_parts_needs_none_for_each() {
    for (most, one, ends) in [
        (4, None, false),
        (3, None, true),
        (4, Some(1), true),
        (4, Some(3), false),
    ] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let parts = cx.step("load").parts(async || Ok(vec![0, 100]));
                let each = async |part: Part<SimTx>, first: i64| {
                    let items = part.read(records(first + 1..=first + 10)).chunks(2);
                    let items = match one {
                        Some(one) => items.max_rejects(one),
                        None => items,
                    };
                    let items = items.map(async |n| match [2, 4, 6, 107].contains(&n) {
                        true => Err("bad")?,
                        false => Ok(n),
                    });
                    items.write(insert).await?;
                    Ok(())
                };
                parts.max_rejects(most).each(1, each).await?;
                Ok(())
            })
            .await
        };
        for name in ["a", "b"] {
            let end = sim.process(name).start(load).await;
            match ends {
                true => assert_eq!(end.error().kind(), ErrorKind::Function),
                false => end.completed(),
            }
            let aside = match (most, one) {
                (3, _) => 3,
                (_, Some(1)) => 2,
                _ => 4,
            };
            assert_eq!(sim.rejects().len(), aside, "{most} {one:?}");
        }
    }
}

// ----- keep_rejected (R21) -----

/// Lines of a file that should be numbers. An error has the line in it, unless it is empty.
#[derive(Debug, Clone)]
struct Lines(Vec<String>);

struct LinesReader(Vec<String>, usize);

impl Source for Lines {
    type Item = i64;
    type Position = usize;
    type Reader = LinesReader;

    async fn describe(&self) -> Result<Value> {
        Ok("lines".into())
    }

    async fn open(&self, after: Option<usize>) -> Result<LinesReader> {
        Ok(LinesReader(self.0.clone(), after.unwrap_or(0)))
    }
}

impl Reader for LinesReader {
    type Item = i64;
    type Position = usize;

    async fn next(&mut self) -> Result<Option<Record<i64, usize>>> {
        let Some(line) = self.0.get(self.1) else {
            return Ok(None);
        };
        self.1 += 1;
        let item = line.parse::<i64>().map_err(|e| match line.is_empty() {
            true => e.into(),
            false => raw(line.clone(), e),
        });
        Ok(Some((item, self.1)))
    }
}

/// The text of each item that was set aside, by its position.
fn texts(sim: &Sim) -> BTreeMap<u64, Option<String>> {
    let rejects = sim.rejects().into_iter();
    let texts = rejects.map(|r| (r.position.as_u64().unwrap(), r.item));
    texts.collect()
}

/// An item is set aside because it cannot be read, turned, written or sent, or because there is no answer. Its text is stored
/// in all of these cases, as it was read, and not as one of the functions has made it.
#[tokio::test(start_paused = true)]
async fn r21_the_text_of_an_item_that_is_set_aside_is_stored() {
    let lines = ["7", "many", "", "4", "8", "9"].map(String::from).to_vec();
    for (kind, keeps) in KINDS[1..]
        .iter()
        .flat_map(|kind| [(*kind, true), (*kind, false)])
    {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(Lines(lines.clone())).chunks(4).max_rejects(9);
            let items = match keeps {
                true => items.keep_rejected(|n| format!("number {n}")),
                false => items,
            };
            // 4 is the bad one, and 8 gets no answer.
            let items = items.map(async |n| match kind == "work" && n == 4 {
                true => Err("bad")?,
                false => Ok(n * 100),
            });
            let result = |n: &i64| match n {
                400 => Err(not_sent("no address")),
                800 => Err(passing("no answer")),
                _ => Ok(()),
            };
            match kind {
                "send" => {
                    let send =
                        async |items: &[i64], _| Ok(items.iter().map(result).collect::<Vec<_>>());
                    items.max_in_doubt(1).send_each(Doubt::Record, send).await
                }
                "send one" => {
                    let items = items.max_in_doubt(1).at_once(2);
                    items.send_one(Doubt::Record, async |n, _| result(n)).await
                }
                _ => {
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        if items.contains(&400) {
                            tx.fail(Cause::Data).await?;
                        }
                        Ok(())
                    };
                    items.write(write).await
                }
            }
        });
        end.await.completed();
        let mut expected = BTreeMap::from([(2, Some("many".to_string())), (3, None)]);
        expected.insert(4, Some("number 4".into()));
        if kind.starts_with("send") {
            expected.insert(5, Some("number 8".into()));
        }
        if !keeps {
            expected.values_mut().for_each(|text| *text = None);
        }
        assert_eq!(texts(&sim), expected, "{kind}");
    }
}

/// The first start dies while 1 to 3 are on their way. The next one reads them, so it knows their texts. 3 is gone by then, and
/// nobody knows that one any more.
#[tokio::test(start_paused = true)]
async fn r21_an_item_in_doubt_has_its_text_if_it_was_read_again() {
    let sim = Sim::new(1);
    let mail = async |p: Process, last: usize| {
        start(p.clone(), async |step| {
            let lines = (1..=last).map(|n| (n * 10).to_string()).collect();
            let items = step.read(Lines(lines)).chunks(3).keep_rejected(as_json);
            let send = async |items: &[i64], again| p.deliver(items, again).await;
            items.send(Doubt::Record, send).await
        })
        .await
    };
    let a = sim.process("a").on("deliver", 1, Fault::DieAfter);
    assert!(mail(a, 3).await.died());
    mail(sim.process("b"), 2).await.completed();
    let expected = [(1, Some("10")), (2, Some("20")), (3, None)];
    assert_eq!(
        texts(&sim),
        expected
            .map(|(at, text)| (at, text.map(String::from)))
            .into()
    );
}

/// A text has at most 4,000 characters, whatever they are, and none of them is one that no database stores.
#[tokio::test(start_paused = true)]
async fn r21_the_text_of_an_item_has_at_most_4000_characters() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let lines = Lines(vec!["1".into(), format!("\0{}", "가".repeat(5000))]);
        let items = step.read(lines).max_rejects(2);
        let items = items.keep_rejected(|_| format!("a\0b{}", "한".repeat(5000)));
        let items = items.map(async |_| Err::<i64, _>("bad".into()));
        items.write(insert).await
    });
    end.await.completed();
    let texts: Vec<_> = texts(&sim).into_values().flatten().collect();
    assert_eq!(texts[0], format!("a\u{fffd}b{}", "한".repeat(3997)));
    assert_eq!(texts[1], format!("\u{fffd}{}", "가".repeat(3999)));
}

/// Behind `with_position` the function gets the item together with that. In front of it the setting would be about other items,
/// so it is refused.
#[tokio::test(start_paused = true)]
async fn r30_the_text_of_an_item_is_made_behind_what_changes_the_items() {
    let sim = Sim::new(1);
    let lines = Lines(vec!["30".into()]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(lines.clone()).with_position();
        let items = items.keep_rejected(as_json).max_rejects(1);
        let items = items.map(async |_| Err::<i64, _>("bad".into()));
        items.write(insert).await
    });
    end.await.completed();
    assert_eq!(texts(&sim), BTreeMap::from([(1, Some("[30,1]".into()))]));

    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(lines).keep_rejected(as_json).with_position();
        items.write(async |_, _| Ok(())).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert!(
        format!("{error:?}").contains("`keep_rejected`"),
        "{error:?}"
    );
}

// ----- what is refused (R30) -----

/// Each of these would do nothing, or something else than it says. So the step ends before it does anything.
#[tokio::test(start_paused = true)]
async fn r30_settings_of_a_step_that_cannot_be_followed_are_refused() {
    for (way, name) in [
        (0, "`or_after(0)`"),
        (1, "`max_reject_share`"),
        (2, "`max_reject_share`"),
        (3, "`max_reject_share`"),
        (4, ""),
        (5, ""),
    ] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3));
            let items = match way {
                0 => items.or_after(Duration::ZERO),
                1 => items.max_reject_share(1.1, 10),
                2 => items.max_reject_share(-0.1, 10),
                3 => items.max_reject_share(f64::NAN, 10),
                4 => items.max_reject_share(0.0, 0).at_least(0),
                _ => items
                    .max_reject_share(1.0, u64::MAX)
                    .or_after(Duration::MAX),
            };
            items.write(insert).await
        });
        let end = end.await;
        if name.is_empty() {
            end.completed();
            continue;
        }
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{name}: {error:?}");
        assert!(format!("{error:?}").contains(name), "{name}: {error:?}");
        assert!(sim.parts().is_empty());
    }
}

/// A step inside of a part sets items aside that the limit of all parts does not count. So it cannot have a share either.
#[tokio::test(start_paused = true)]
async fn r30_a_step_inside_of_a_part_has_no_share_beside_the_limit_of_all_parts() {
    let sim = Sim::new(1);
    let end = sim.process("a");
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let parts = cx.step("outer").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, _: i64| {
                let items = part.step("inner").read(records(1..=3));
                items.max_reject_share(0.5, 1).write(insert).await?;
                Ok(())
            };
            parts.max_rejects(5).each(1, each).await?;
            Ok(())
        })
        .await
    };
    let error = end.start(load).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert!(
        format!("{error:?}").contains("`max_rejects` for all its parts"),
        "{error:?}"
    );
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! { "settings.rs":
        r21_no_more_than_a_share_of_the_records_is_set_aside
        r21_every_start_ends_at_the_same_item_whatever_happens
        r21_the_share_and_the_number_hold_together
        r21_the_limit_of_all_parts_needs_none_for_each
        r21_the_text_of_an_item_that_is_set_aside_is_stored
        r21_an_item_in_doubt_has_its_text_if_it_was_read_again
        r21_the_text_of_an_item_has_at_most_4000_characters
    }
}
