//! Steps that read ahead, or have a function compute on several threads: R17, R26 and R27 of docs/rules.md.

use batchwright::{
    Cx, Error, ErrorKind, Job, Part, Report, Result, Source, bad, fatal, pages, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde_json::{Value, json};
use std::any::Any;
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::sleep;

async fn insert(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// What is kept of an item that is set aside is made of what the source gives, and that is the same with `ahead`.
#[tokio::test(start_paused = true)]
async fn r21_the_text_of_an_item_is_kept_although_it_is_read_ahead() {
    for ahead in [1, 100] {
        let sim = Sim::new(1);
        let work = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let items = cx.step("load").read(records(1..=9)).max_rejects(1);
                let items = items.keep_rejected(|n| format!("number {n}")).ahead(ahead);
                let items = items.map(async |n| match n {
                    4 => Err("this one is bad".into()),
                    n => Ok(n),
                });
                Ok(items.write(insert).await.map(drop)?)
            })
            .await
        };
        sim.process("a").start(work).await.completed();
        let rejects = sim.rejects();
        assert_eq!(rejects.len(), 1);
        assert_eq!(rejects[0].item.as_deref(), Some("number 4"));
    }
}

/// How a step reads. It can be another way in every start.
#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    Plain,
    Ahead(usize),
    Compute(usize),
    /// One around the other.
    All,
}

const WAYS: [How; 6] = [
    How::Ahead(1),
    How::Ahead(100),
    How::Compute(1),
    How::Compute(4),
    How::All,
    How::Plain,
];

/// Loads what a source gives.
async fn load<S>(p: Process, source: S, how: How, chunk: usize) -> Result<Report<()>, Error>
where
    S: Source<Item = i64, Position = i64, Reader: 'static>,
{
    p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
        let items = cx.step("load").read(source).chunks(chunk).max_rejects(9);
        match how {
            How::Plain => items.write(insert).await?,
            How::Ahead(n) => items.ahead(n).write(insert).await?,
            How::Compute(n) => items.compute(n, Ok).write(insert).await?,
            How::All => {
                let items = items.ahead(3).compute(2, Ok).ahead(5);
                items.write(insert).await?
            }
        };
        Ok(())
    })
    .await
}

/// What a start has ended with. A panic goes through all of it, or the engine makes an error of it.
fn words(end: Result<End<Report<()>>, Box<dyn Any + Send>>) -> String {
    match end {
        Ok(End::Returned(ended)) => ended.map_or_else(|e| format!("{e:?}"), |_| "done".into()),
        Ok(End::Died) => "died".into(),
        Err(panic) => panic.downcast_ref::<&str>().unwrap().to_string(),
    }
}

/// The rows come once each and in their order, and the records that cannot be read are set aside, however each start reads.
#[tokio::test(start_paused = true)]
async fn r26_a_run_goes_on_whether_it_reads_ahead_or_not() {
    for first in WAYS {
        for next in WAYS {
            let sim = Sim::new(1);
            let source = || records([5, 3, 8, 1, 9, 2, 7, 4, 6]).broken([8, 4]);
            for (nth, how) in [(1, first), (2, next)] {
                let p = sim.process("a").on("commit", nth, Fault::DieAfter);
                assert!(
                    p.start(async |p| load(p, source(), how, 2).await)
                        .await
                        .died()
                );
            }
            let b = sim.process("b");
            let end = b.start(async |p| load(p, source(), first, 2).await);
            end.await.completed();
            assert_eq!(
                sim.keys("rows"),
                [5, 3, 1, 9, 2, 7, 6],
                "{first:?}, {next:?}"
            );
            let aside = sim.rejects().into_iter().map(|r| (r.position, r.kind));
            assert!(aside.eq([(json!(8), "read"), (json!(4), "read")]));
        }
    }
}

#[test]
fn r26_what_is_read_ahead_is_written_once_whatever_happens() {
    for how in [How::Ahead(5), How::Compute(2)] {
        let program = async |p: Process| {
            let numbers = p.numbers(1..=13);
            load(p, numbers, how, 3).await
        };
        let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
            assert_eq!(sim.keys("rows"), (1..=13).collect::<Vec<_>>());
            assert_eq!(sim.parts()[0].position, Some(json!(13)));
        });
        explorer.pairs(200).run();
    }
}

/// Reading panics behind the first chunks. If this looked like the end, the run would be completed without the rest.
#[tokio::test(start_paused = true)]
async fn r26_a_panic_while_reading_ahead_is_not_the_end_of_the_source() {
    for how in WAYS {
        let (sim, is_broken) = (Sim::new(1), Arc::new(AtomicBool::new(true)));
        let source = || {
            let is_broken = Arc::clone(&is_broken);
            let fetch = move |after: Option<i64>| {
                let is_broken = Arc::clone(&is_broken);
                async move {
                    let after = after.unwrap_or(0);
                    if after >= 50 && is_broken.load(Relaxed) {
                        panic!("a bug in the query");
                    }
                    Ok((after + 1..=100).take(10).collect::<Vec<i64>>())
                }
            };
            pages("n", fetch, |n| *n)
        };
        for name in ["a", "b"] {
            let p = sim.process(name);
            let end = p.start(async |p| load(p, source(), how, 7).await);
            let end = words(AssertUnwindSafe(end).catch_unwind().await);
            assert!(end.contains("a bug in the query"), "{how:?}: {end}");
            assert!(!sim.completed(), "{how:?}");
            assert!(sim.keys("rows").len() < 60, "{how:?}");
        }
        is_broken.store(false, Relaxed);
        let c = sim.process("c");
        c.start(async |p| load(p, source(), how, 7).await)
            .await
            .completed();
        assert_eq!(sim.keys("rows"), (1..=100).collect::<Vec<_>>());
    }
}

/// The step ends at the same place as without reading ahead, in every start.
#[tokio::test(start_paused = true)]
async fn r27_a_mistake_in_pages_that_are_read_ahead_ends_every_start() {
    for how in WAYS {
        let sim = Sim::new(1);
        // 30 and 31 have changed places.
        let fetch = |after: Option<i64>| {
            let all = (1..30).chain([31, 30]).chain(32..=50);
            let page = all.filter(|n| after.is_none_or(|after| *n > after)).take(8);
            let page: Vec<i64> = page.collect();
            async move { Ok(page) }
        };
        for name in ["a", "b", "c"] {
            let p = sim.process(name);
            let end = p.start(async |p| load(p, pages("n", fetch, |n| *n), how, 5).await);
            let error = end.await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{how:?}: {text}");
            assert!(text.contains("`n` 30 came after 31"), "{how:?}: {text}");
            // Each page begins with the last item of the one before it.
            assert_eq!(sim.keys("rows"), (1..=28).collect::<Vec<_>>(), "{how:?}");
        }
    }
}

/// What is not saved yet comes again. Nobody can wait for that in a task of its own, so the step says what does not go together.
#[tokio::test(start_paused = true)]
async fn r27_a_query_for_what_is_not_done_yet_cannot_be_read_ahead() {
    for how in WAYS {
        let sim = Sim::new(1);
        let source = || {
            let sim = sim.clone();
            let fetch = move |_: Option<i64>| {
                let done = sim.keys("rows");
                let left = (1..=50).filter(|n| !done.contains(n));
                let page: Vec<i64> = left.take(10).collect();
                async move { Ok(page) }
            };
            pages("n", fetch, |n| *n)
        };
        let p = sim.process("a");
        let end = p.start(async |p| load(p, source(), how, 7).await).await;
        if how == How::Plain {
            end.completed();
            continue;
        }
        let error = end.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{how:?}: {text}");
        for part in ["not done yet", "`ahead`", "`compute`"] {
            assert!(text.contains(part), "{how:?}: {text}");
        }
        assert!(!sim.completed(), "{how:?}");
    }
}

/// The function gets everything again after an error that passes, and only a bad item is set aside.
#[tokio::test(start_paused = true)]
async fn r21_an_item_whose_function_fails_on_its_thread_is_to_blame() {
    for threads in [1, 3] {
        let (sim, busy) = (Sim::new(1), Arc::new(AtomicI64::new(3)));
        let work = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let busy = Arc::clone(&busy);
                let compute = move |n: i64| match n {
                    4 | 11 => Err(format!("{n} has no price").into()),
                    7 => Err(bad(passing("no such host"))),
                    9 if busy.fetch_sub(1, Relaxed) > 0 => Err(passing("the disk is busy")),
                    _ => Ok((n, 10 * n)),
                };
                let items = cx.step("price").read(records(1..=12)).max_rejects(3);
                let items = items.compute(threads, compute).chunks(5);
                let write = async |tx: &mut SimTx, items: &[(i64, i64)]| {
                    for (n, price) in items {
                        tx.insert("rows", *n, *price).await?;
                    }
                    Ok(())
                };
                items.write(write).await?;
                Ok(())
            })
            .await
        };
        sim.process("a").start(work).await.completed();
        let rows: BTreeMap<_, _> = sim
            .rows("rows")
            .into_iter()
            .map(|row| (row.key, row.value))
            .collect();
        let expected = [1, 2, 3, 5, 6, 8, 9, 10, 12].map(|n| (n, format!("{}", 10 * n)));
        assert_eq!(rows, BTreeMap::from(expected));
        let aside = sim.rejects().into_iter().map(|r| (r.position, r.reason));
        let expected = [
            (4, "4 has no price"),
            (7, "no such host"),
            (11, "11 has no price"),
        ];
        assert!(aside.eq(expected.map(|(n, why)| (json!(n), why.to_string()))));
    }
}

#[tokio::test(start_paused = true)]
async fn r21_a_function_on_its_thread_can_say_that_it_is_no_use_to_go_on() {
    let sim = Sim::new(1);
    for name in ["a", "b"] {
        let p = sim.process(name);
        let end = p.start(async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let items = cx.step("price").read(records(1..=12)).max_rejects(9);
                let items = items.chunks(2).compute(2, |n| match n {
                    6 => Err(fatal("there is no price list")),
                    n => Ok(n),
                });
                items.write(insert).await?;
                Ok(())
            })
            .await
        });
        let error = end.await.error();
        assert!(
            format!("{error:?}").contains("there is no price list"),
            "{error:?}"
        );
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5]);
        assert!(sim.rejects().is_empty());
    }
}

/// Every part has its own task and its own threads, here and in another process.
#[tokio::test(start_paused = true)]
async fn r17_the_parts_of_a_step_read_ahead_beside_each_other() {
    let sim = Sim::new(1);
    let work = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
            let parts = cx.step("load").parts(async || Ok((0..6).collect()));
            let each = async |part: Part<SimTx>, tens: i64| {
                let numbers = part.read(p.numbers(100 * tens + 1..=100 * tens + 30));
                let numbers = numbers.chunks(4).ahead(10).compute(2, |n| Ok(-n));
                numbers.write(insert).await?;
                Ok(())
            };
            parts.each(3, each).await?;
            Ok(())
        })
        .await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let (a, b) = tokio::join!(a.start(work), b.start(work));
    a.completed();
    b.completed();
    let mut rows = sim.keys("rows");
    rows.sort_unstable();
    let expected = (0..6).flat_map(|tens| 100 * tens + 1..=100 * tens + 30);
    let mut expected: Vec<i64> = expected.map(|n| -n).collect();
    expected.sort_unstable();
    assert_eq!(rows, expected);
}

/// To read a page takes as long as to write it.
#[tokio::test(start_paused = true)]
async fn r26_reading_goes_on_while_a_chunk_is_written() {
    let mut took = vec![];
    for how in [How::Plain, How::Ahead(10), How::Compute(1)] {
        let sim = Sim::new(1);
        let fetch = async |after: Option<i64>| {
            sleep(Duration::from_secs(1)).await;
            let next = after.unwrap_or(0) + 1;
            Ok((next..=100).take(10).collect::<Vec<i64>>())
        };
        let write = async |tx: &mut SimTx, items: &[i64]| {
            sleep(Duration::from_secs(1)).await;
            insert(tx, items).await
        };
        let p = sim.process("a");
        let end = p.start(async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let items = cx.step("load").read(pages("n", fetch, |n| *n)).chunks(10);
                match how {
                    How::Ahead(n) => items.ahead(n).write(write).await?,
                    How::Compute(n) => items.compute(n, Ok).write(write).await?,
                    _ => items.write(write).await?,
                };
                Ok(())
            })
            .await
        });
        end.await.completed();
        took.push(sim.elapsed().as_secs());
    }
    // 10 chunks, and 13 queries.
    assert!((23..=26).contains(&took[0]), "{took:?}");
    assert!(took[1] <= 15 && took[2] <= 15, "{took:?}");
}

/// They come with the position, whichever of them is called first.
#[tokio::test(start_paused = true)]
async fn r27_the_position_of_an_item_goes_with_it_to_the_function() {
    let sim = Sim::new(1);
    let p = sim.process("a");
    let end = p.start(async |p: Process| {
        p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
            let items = cx.step("first").read(records([5, 3, 8])).with_position();
            let items = items.ahead(2).compute(2, |(n, at)| Ok(n + 10 * at));
            items.write(insert).await?;
            let items = cx.step("last").read(records([5, 3, 8])).ahead(2);
            let items = items.compute(2, |n| Ok(-n)).with_position();
            let items = items.map(async |(n, at)| Ok(n + 1000 * at));
            items.write(insert).await?;
            Ok(())
        })
        .await
    });
    end.await.completed();
    assert_eq!(sim.keys("rows"), [55, 33, 88, 4995, 2997, 7992]);
}

/// A run that has begun with other settings is refused before anything is read, also if that is a task of its own.
#[tokio::test(start_paused = true)]
async fn r28_a_source_that_is_read_ahead_is_still_the_same_one() {
    let source = |of: &str| {
        let fetch = async |after: Option<i64>| Ok((after.unwrap_or(0) + 1..=7).collect());
        pages("n", fetch, |n| *n).of(of)
    };
    for how in WAYS {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 1, Fault::DieAfter);
        let died = a
            .start(async |p| load(p, source("all"), how, 2).await)
            .await;
        assert!(died.died());
        let part = &sim.parts()[0];
        let said = (part.source.clone(), part.settings.clone());
        let expected: [Value; 2] = [json!({ "key": "n" }), json!({ "of": "all" })];
        assert_eq!(said, (Some(expected[0].clone()), Some(expected[1].clone())));
        let b = sim.process("b");
        let end = b.start(async |p| load(p, source("some"), how, 2).await);
        assert_eq!(end.await.error().kind(), ErrorKind::Changed, "{how:?}");
        assert_eq!(sim.keys("rows"), [1, 2]);
    }
}

#[tokio::test(start_paused = true)]
async fn r30_to_read_nothing_ahead_or_to_compute_on_no_thread_is_refused() {
    for (how, what) in [
        (How::Ahead(0), "`ahead(0)`"),
        (How::Compute(0), "`compute(0, ..)`"),
    ] {
        let sim = Sim::new(1);
        let p = sim.process("a");
        let end = p.start(async |p| load(p, records(1..=3), how, 2).await);
        let error = end.await.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
        assert!(text.contains(what) && text.contains("`load`"), "{text}");
        assert!(sim.keys("rows").is_empty());
    }
}
