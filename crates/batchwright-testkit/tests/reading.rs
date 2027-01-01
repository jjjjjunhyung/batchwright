//! How a chunk comes about: what is read for it, which functions are called, and when something is tried again. R17, R19 and R26 of
//! docs/rules.md.

use batchwright::{
    Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result, Source, Step,
    pages,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::Value;
use std::sync::Arc;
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
}

const WAYS: [Way; 5] = [
    Way::Write,
    Way::Send(Doubt::Resend),
    Way::Send(Doubt::Record),
    Way::SendEach(Doubt::Resend),
    Way::SendEach(Doubt::Record),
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

/// The source of a service that gives ten rows on each page, and says which page a row is on. Whoever goes on after the first row of a page
/// passes over the others. Every start says so, and none of them saves anything.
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

/// Only one pair has the same position, at every place there is, also as the last record of one chunk and the first one of the next. What
/// is saved are the chunks in front of the one with the first of them.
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

/// The source begins at the position that it gets, and not behind it. So a start that goes on after 3 would get that one once more, and
/// write it twice.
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

/// Three files, and the second one has a record twice. The others are written, by one process or by two, and every start names the second.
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

/// A query for what is not done yet does not look at the key. The next page has other rows only once those of the last one are saved, so
/// nothing may be read behind a chunk before that.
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
