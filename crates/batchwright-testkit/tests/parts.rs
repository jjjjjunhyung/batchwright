//! Parts and their owners: the rules R10 to R15.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::store::{Cause, StepId, Store};
use batchwright::{
    Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, Step, bad, pages, passing,
};
use batchwright_testkit::budget;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::future::{pending, poll_fn};
use std::iter::successors;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::{LocalSet, spawn_local, yield_now};
use tokio::time::{sleep, timeout};

/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);
/// Far less than a lease.
const AT_ONCE: Duration = Duration::from_secs(2);

/// A job made of the steps in `work`.
async fn job<T>(
    p: Process,
    work: impl AsyncFnOnce(&Process, &Cx<SimTx>) -> Result<T>,
) -> Result<Report<T>, Error>
where
    T: Serialize + DeserializeOwned,
{
    let work = async |cx| work(&p, &cx).await;
    p.job(Job::new("job", "1"), work).await
}

/// Starts such a job in a process.
async fn start<T>(
    p: &Process,
    work: impl AsyncFnOnce(&Process, &Cx<SimTx>) -> Result<T>,
) -> End<Report<T>>
where
    T: Serialize + DeserializeOwned,
{
    p.start(async |p| job(p, work).await).await
}

/// A step with a part for each file. Each part writes one row, which says how often it was written.
/// The files are worked on one after the other.
async fn files(
    p: &Process,
    cx: &Cx<SimTx>,
    split: impl AsyncFn() -> Result<Vec<i64>>,
) -> Result<()> {
    let each = async |part: Part<SimTx>, file| {
        let work = async |tx: &mut SimTx| {
            p.point("writing").await?;
            tx.upsert("files", file, "").await
        };
        Ok(part.tx(work).await?)
    };
    cx.step("files").parts(split).each(1, each).await?;
    Ok(())
}

/// Work that takes some time.
async fn takes(time: Duration) -> Result<()> {
    sleep(time).await;
    Ok(())
}

/// How often a process came to this point.
fn times(p: &Process, point: &str) -> usize {
    let points = p.points();
    points.iter().filter(|p| p.name == point).count()
}

// ----- R10 -----

#[tokio::test(start_paused = true)]
async fn r10_the_first_split_is_used_by_every_later_start() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![1, 2, 3])).await;
    let a = sim.process("a").on("writing", 2, Fault::DieBefore);
    assert!(start(&a, work).await.died());
    // The day after, there are other files.
    let split = async || panic!("it was split before");
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    start(&sim.process("b"), work).await.completed();
    assert_eq!(sim.keys("files"), [1, 3, 2]);
}

#[tokio::test(start_paused = true)]
async fn r10_a_split_that_failed_is_made_again() {
    let sim = Sim::new(1);
    let split = async || Err("no files yet".into());
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    let error = start(&sim.process("a"), work).await.error();
    assert!(error.to_string().contains("`files`"), "{error}");
    assert!(sim.steps().is_empty());
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![4, 5])).await;
    start(&sim.process("b"), work).await.completed();
    assert_eq!(sim.keys("files"), [4, 5]);
}

/// Every call of the function makes another split. In the end all parts are there, and all of them
/// are from the same call.
#[test]
fn r10_one_split_is_used_whole_whatever_happens() {
    let calls = Cell::new(0);
    let split = async || {
        calls.set(calls.get() + 1);
        let tens = 10 * calls.get();
        Ok(vec![tens + 1, tens + 2, tens + 3])
    };
    let program = async |p| job(p, async |p, cx| files(p, cx, split).await).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let mut rows = sim.rows("files");
        rows.sort_by_key(|row| row.key);
        let tens = rows[0].key - 1;
        let rows: Vec<_> = rows
            .iter()
            .map(|row| (row.key - tens, row.writes))
            .collect();
        assert_eq!(rows, [(1, 1), (2, 1), (3, 1)]);
    });
    explorer.processes(2).pairs(500).run();
}

/// The folder with the files cannot be read at first.
#[tokio::test(start_paused = true)]
async fn r10_a_split_is_made_again_after_a_passing_error() {
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let split = async || {
            p.point("folder").await?;
            Ok(vec![1, 2])
        };
        files(p, cx, split).await
    };
    let sim = Sim::new(1);
    let away = || Fault::FailBefore(Cause::Passing);
    let a = sim.process("a").on("folder", 1, away());
    let a = a.on("folder", 2, away());
    start(&a, work).await.completed();
    assert_eq!((times(&a, "folder"), sim.keys("files")), (3, vec![1, 2]));

    // It is tried again for two minutes, and then it was a function of the job that failed.
    let sim = Sim::new(1);
    let split = async || Err(passing("the folder is not there"));
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(error.kind(), ErrorKind::Function, "{error}");
    let text = whole(&error);
    assert!(
        text.contains("`files`") && text.contains("not there"),
        "{text}"
    );
    let ended = sim.elapsed().as_secs();
    assert!((115..=125).contains(&ended), "{ended}");
}

/// The step `files` with one part for each of these, or as one piece of work.
async fn split_or_whole(p: &Process, cx: &Cx<SimTx>, split: Option<Vec<i64>>) -> Result<()> {
    match split {
        Some(split) => files(p, cx, async || Ok(split.clone())).await,
        None => {
            let work = async |tx: &mut SimTx| {
                p.point("writing").await?;
                tx.upsert("files", 1, "").await
            };
            Ok(cx.step("files").tx(work).await?)
        }
    }
}

#[tokio::test(start_paused = true)]
async fn r10_a_step_cannot_become_one_that_is_split_and_the_other_way_round() {
    for (before, now) in [
        (Some(vec![1, 2]), None),
        (Some(vec![1]), None),
        (None, Some(vec![1, 2])),
    ] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("writing", 1, Fault::DieBefore);
        let before = async |p: &Process, cx: &Cx<SimTx>| {
            split_or_whole(p, cx, before.clone()).await //
        };
        assert!(start(&a, before).await.died());
        sleep(LEASE).await;
        let b = sim.process("b");
        let now = async |p: &Process, cx: &Cx<SimTx>| split_or_whole(p, cx, now.clone()).await;
        let error = start(&b, now).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
        assert!(error.to_string().contains("`files`"), "{error}");
        assert_eq!(times(&b, "writing"), 0);
        // It has given back what it took, so nobody waits for its lease.
        let refused = sim.elapsed();
        start(&sim.process("c"), before).await.completed();
        assert!(sim.elapsed() - refused < AT_ONCE);
    }
}

/// Nobody had an owner number yet, so there is no lease to wait for.
#[tokio::test(start_paused = true)]
async fn r10_a_split_that_nobody_began_to_work_on_is_taken_at_once() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![1, 2])).await;
    let a = sim.process("a").on("split", 1, Fault::DieAfter);
    assert!(start(&a, work).await.died());
    start(&sim.process("b"), work).await.completed();
    assert_eq!(sim.keys("files"), [1, 2]);
    assert!(sim.elapsed() < AT_ONCE);
}

/// This is not an error. There was nothing to do on that day.
#[tokio::test(start_paused = true)]
async fn r10_a_step_without_parts_is_done() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let split = async || {
        calls.set(calls.get() + 1);
        Ok(vec![])
    };
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    let a = sim.process("a").on("finish", 1, Fault::DieBefore);
    assert!(start(&a, work).await.died());
    let report = start(&sim.process("b"), work).await.ok();
    assert!(report.steps[0].done);
    assert_eq!(calls.get(), 1);
}

#[tokio::test(start_paused = true)]
async fn r10_a_step_can_have_1000_parts() {
    let sim = Sim::new(1);
    let split = async || Ok((1..=1000).collect());
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    start(&sim.process("a"), work).await.completed();
    assert!(sim.keys("files").into_iter().eq(1..=1000));
}

/// Two files with two sheets each. `a` dies in the second sheet of the first file.
#[tokio::test(start_paused = true)]
async fn r10_a_step_inside_of_a_part_is_split_once_too() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>, sheets: [i64; 2]| {
        let files = cx.step("files").parts(async || Ok(vec![10, 20]));
        let each = async |file: Part<SimTx>, tens: i64| {
            let sheets = file.step("sheets").parts(async || Ok(sheets.to_vec()));
            let each = async |sheet: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    p.point("writing").await?;
                    tx.upsert("sheets", tens + n, "").await
                };
                Ok(sheet.tx(work).await?)
            };
            sheets.each(1, each).await?;
            Ok(())
        };
        files.each(1, each).await?;
        Ok(())
    };
    let a = sim.process("a").on("writing", 2, Fault::DieBefore);
    let end = start(&a, async |p, cx| work(p, cx, [1, 2]).await).await;
    assert!(end.died());
    let b = sim.process("b");
    let end = start(&b, async |p, cx| work(p, cx, [5, 6]).await).await;
    end.completed();
    let mut sheets = sim.keys("sheets");
    sheets.sort();
    // The second file was split by `b`.
    assert_eq!(sheets, [11, 12, 25, 26]);
}

/// Splits a step into parts with these inputs. Returns what each part got in the next start.
async fn inputs<I>(inputs: Vec<I>) -> (Sim, Result<Vec<(usize, I)>, Error>)
where
    I: Serialize + DeserializeOwned + Clone,
{
    let sim = Sim::new(1);
    let got = RefCell::new(vec![]);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let parts = cx.step("parts").parts(async || Ok(inputs.clone()));
        let each = async |part: Part<SimTx>, input: I| {
            got.borrow_mut().push((part.number(), input));
            Ok(part.run(async |_| Ok(())).await?)
        };
        parts.each(1, each).await?;
        Ok(())
    };
    // It stops after it has stored the split, if it comes to that.
    let end = start(&sim.process("a").on("split", 1, Fault::Stop), work).await;
    let kind = end.error().kind();
    assert_eq!((kind, got.borrow().len()), (ErrorKind::Stopped, 0));
    let result = match start(&sim.process("b"), work).await {
        End::Returned(result) => result.map(|_| got.into_inner()),
        End::Died => unreachable!("it has no fault"),
    };
    (sim, result)
}

#[tokio::test(start_paused = true)]
async fn r10_the_input_of_a_part_comes_back_exactly() {
    let all = vec![
        (u64::MAX, 0.1 + 0.2, Some("é \u{0} \" \n".to_owned()), ()),
        (0, -0.0, None, ()),
        (1, f64::MAX, Some(String::new()), ()),
    ];
    let (_, got) = inputs(all.clone()).await;
    let expected: Vec<_> = all.into_iter().enumerate().collect();
    assert_eq!(got.unwrap(), expected);
}

/// JSON has no NaN, and the keys of an object are texts. If such a split was stored, no process
/// could ever work on its parts.
#[tokio::test(start_paused = true)]
async fn r10_inputs_that_cannot_be_kept_are_refused_before_they_are_stored() {
    async fn refused<I: Serialize + DeserializeOwned + Clone>(input: I) {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let parts = cx.step("parts").parts(async || Ok(vec![input.clone()]));
            parts
                .each(1, async |_, _| panic!("there is no part"))
                .await?;
            Ok(())
        };
        start(&sim.process("a"), work).await.error();
        assert!(sim.steps().is_empty());
    }
    refused(BTreeMap::from([((1, 2), 3)])).await;
    refused(f64::NAN).await;
}

// ----- R11 -----

/// Two processes with three workers each, so one of the six always waits for a part. The work takes
/// longer than a lease.
#[tokio::test(start_paused = true)]
async fn r11_a_part_is_worked_on_by_one_worker_at_a_time() {
    for seed in 1..=10 {
        let sim = Sim::new(seed);
        let calls = RefCell::new(vec![]);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok((1..=5).collect()));
            let each = async |part: Part<SimTx>, file: i64| {
                calls.borrow_mut().push(file);
                let work = async |_| takes(Duration::from_secs(100)).await;
                Ok(part.run(work).await?)
            };
            files.each(3, each).await?;
            Ok(())
        };
        let (a, b) = (sim.process("a"), sim.process("b"));
        let (a, b) = tokio::join!(start(&a, work), start(&b, work));
        a.completed();
        b.completed();
        let mut calls = calls.into_inner();
        calls.sort();
        assert_eq!(calls, [1, 2, 3, 4, 5], "seed {seed}");
    }
}

#[tokio::test(start_paused = true)]
async fn r11_a_part_is_taken_over_when_its_lease_ran_out() {
    for (lease, secs) in [(None, 30), (Some(90), 90)] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let mut job = Job::new("job", "1");
            if let Some(secs) = lease {
                job = job.lease(Duration::from_secs(secs));
            }
            let work = async |cx| files(&p, &cx, async || Ok(vec![1])).await;
            p.job(job, work).await
        };
        let a = sim.process("a").on("writing", 1, Fault::DieBefore);
        assert!(a.start(program).await.died());
        sim.process("b").start(program).await.completed();
        let took = sim.elapsed();
        assert!(took >= Duration::from_secs(secs), "{took:?}");
        assert!(took < Duration::from_secs(secs) + AT_ONCE, "{took:?}");
    }
}

/// Two runs that are the same in everything else. Zero means that nobody has the part.
#[tokio::test(start_paused = true)]
async fn r11_every_owner_gets_a_random_number_of_its_own() {
    let owners = RefCell::new(vec![]);
    for _ in 0..2 {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![(); 5]));
            let each = async |part: Part<SimTx>, ()| {
                owners.borrow_mut().push(sim.parts()[part.number()].owner);
                Ok(part.run(async |_| Ok(())).await?)
            };
            files.each(1, each).await?;
            Ok(())
        };
        start(&sim.process("a"), work).await.completed();
    }
    let mut owners = owners.into_inner();
    owners.sort();
    owners.dedup();
    assert_eq!(owners.len(), 10);
    assert!(!owners.contains(&0));
}

/// The process has the part, although it did not hear of it. It must not wait for its own lease.
#[tokio::test(start_paused = true)]
async fn r11_a_process_that_missed_the_answer_has_its_part() {
    let sim = Sim::new(1);
    let lost = Fault::FailAfter(Cause::Passing);
    let a = sim.process("a").on("take", 2, lost);
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![1])).await;
    start(&a, work).await.completed();
    assert!(sim.elapsed() < AT_ONCE);
}

/// The process lives on, such as a server that has a time limit for a job, or one where the job has
/// a bug. Nobody works on the part any more, so somebody else has to get it.
#[tokio::test(start_paused = true)]
async fn r11_a_start_that_was_dropped_does_not_keep_its_parts() {
    for panics in [false, true] {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let work = async |again: bool| {
                takes(Duration::from_secs(5)).await?;
                assert!(again || !panics, "a bug");
                takes(Duration::from_secs(5)).await
            };
            Ok(cx.step("step").run(work).await?)
        };
        let a = sim.process("a");
        let dropped = timeout(Duration::from_secs(8), start(&a, work));
        let end = AssertUnwindSafe(dropped).catch_unwind().await;
        assert_eq!(end.is_err(), panics);
        assert!(end.is_err() || end.is_ok_and(|end| end.is_err()));
        start(&sim.process("b"), work).await.completed();
        assert!(sim.elapsed() < Duration::from_secs(20) + LEASE);
    }
}

/// The job does not wait for its step any longer and goes on with something else, while `b` wants to
/// do the step.
#[tokio::test(start_paused = true)]
async fn r11_a_step_that_was_dropped_does_not_keep_its_part() {
    let sim = Sim::new(1);
    let step = async |cx: &Cx<SimTx>| {
        let work = async |_| takes(Duration::from_secs(5)).await;
        cx.step("step").run(work).await
    };
    let hurried = async |_: &Process, cx: &Cx<SimTx>| {
        let dropped = timeout(Duration::from_secs(1), step(cx)).await;
        assert!(dropped.is_err());
        takes(LEASE * 10).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(2)).await;
        start(&b, async |_, cx| Ok(step(cx).await?))
            .await
            .completed();
        assert!(sim.elapsed() < LEASE * 2);
    };
    tokio::join!(start(&a, hurried), later);
}

/// The same at every moment, also while the step takes its part or gives it back.
#[tokio::test(start_paused = true)]
async fn r11_a_step_does_not_keep_its_part_whenever_it_is_dropped() {
    for millis in (1..40).chain(1000..1040) {
        let sim = Sim::new(millis);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let fails = cx.step("step").run(async |_| {
                sleep(Duration::from_secs(1)).await;
                Err::<(), _>("it broke".into())
            });
            let _ = timeout(Duration::from_millis(millis), fails).await;
            sleep(AT_ONCE).await;
            assert!(sim.leases().iter().all(|l| l.owner == 0), "{millis} ms");
            Ok(())
        };
        start(&sim.process("a"), work).await.error();
    }
}

/// The answer to `take` is there already, but the job looks first at what makes it drop the step.
#[tokio::test(start_paused = true)]
async fn r11_a_step_does_not_keep_a_part_whose_owner_was_never_told() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let step = cx.step("step").run(async |_| takes(AT_ONCE).await);
        // Nothing wakes this up, so the job only looks at it when there is an answer for the step.
        let is_taken = poll_fn(|_| match sim.leases().iter().any(|l| l.owner != 0) {
            true => Poll::Ready(()),
            false => Poll::Pending,
        });
        tokio::select! {
            biased;
            () = is_taken => {}
            done = step => done?,
        }
        sleep(AT_ONCE).await;
        assert!(sim.leases().iter().all(|l| l.owner == 0));
        Ok(())
    };
    start(&sim.process("a"), work).await.error();
}

/// The way the documentation of [`Job::run`] shows it, in real time. The job keeps its thread busy
/// for longer than its lease and never waits, while another process is after the same part.
#[tokio::test]
async fn r11_a_job_on_a_thread_of_its_own_can_keep_it_busy() {
    let sim = Sim::new(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let running = ["a", "b"].map(|name| {
        let (p, calls) = (sim.process(name), calls.clone());
        let runtime = Handle::current();
        tokio::task::spawn_blocking(move || {
            let job = Job::new("busy", "1").lease(Duration::from_secs(1));
            let work = async |cx: Cx<SimTx>| {
                let step = cx.step("busy");
                let work = async |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(2500));
                    Ok(())
                };
                Ok(step.run(work).await?)
            };
            runtime.block_on(job.run(&p, work))
        })
    });
    // Meanwhile the thread of the test goes on with other work.
    let mut others = 0;
    while !running.iter().all(|job| job.is_finished()) {
        sleep(Duration::from_millis(50)).await;
        others += 1;
    }
    for job in running {
        assert!(job.await.unwrap().is_ok());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(others >= 25, "only {others}");
}

// ----- R12 -----

/// A step that writes the numbers 1 to 7 in chunks of 3. A row says how often it was written.
async fn load(p: &Process, cx: &Cx<SimTx>) -> Result<()> {
    let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
    let write = async |tx: &mut SimTx, items: &[i64]| {
        p.point("writing").await?;
        for n in items {
            tx.upsert("rows", *n, "").await?;
        }
        Ok(())
    };
    numbers.write(write).await?;
    Ok(())
}

/// Starts `a`, and `b` a second later. `a` is frozen for so long that `b` takes over and is done
/// when it wakes up. Then its heartbeat hangs, which is call number `beat`, so that it goes on until
/// it wants to save. Both have to succeed, and nothing that `b` has saved may change any more.
async fn frozen<T>(
    point: &'static str,
    nth: usize,
    beat: usize,
    work: impl AsyncFn(&Process, &Cx<SimTx>) -> Result<T>,
) -> (Sim, [T; 2])
where
    T: Serialize + DeserializeOwned,
{
    let sim = Sim::new(1);
    let a = sim.process("a").on(point, nth, Fault::FreezeBefore(50));
    let a = a.on("beat", beat, Fault::HangBefore);
    let b = sim.process("b");
    let later = async {
        sleep(Duration::from_secs(1)).await;
        let report = start(&b, &work).await.ok();
        assert!(sim.elapsed() < Duration::from_secs(50));
        (report.value, sim.parts(), sim.rows("rows"))
    };
    let (a, (b, parts, rows)) = tokio::join!(start(&a, &work), later);
    assert_eq!((sim.parts(), sim.rows("rows")), (parts, rows));
    (sim, [a.ok().value, b])
}

#[tokio::test(start_paused = true)]
async fn r12_an_owner_that_was_frozen_in_its_writer_cannot_save() {
    let (sim, _) = frozen("writing", 2, 2, load).await;
    let rows = sim.rows("rows");
    let rows: Vec<_> = rows.iter().map(|row| (row.key, &*row.process)).collect();
    let by_b = [4, 5, 6, 7].map(|n| (n, "b"));
    assert_eq!(rows, [&[(1, "a"), (2, "a"), (3, "a")][..], &by_b].concat());
}

/// Each of them would return its own number.
#[tokio::test(start_paused = true)]
async fn r12_an_owner_that_was_frozen_in_a_run_returns_what_its_successor_did() {
    for in_tx in [false, true] {
        let calls = Cell::new(0);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            calls.set(calls.get() + 1);
            let number = calls.get();
            let step = cx.step("number");
            let result = match in_tx {
                false => {
                    step.run(async |_| p.point("in it").await.map(|()| number))
                        .await
                }
                true => {
                    step.tx(async |_| p.point("in it").await.map(|()| number))
                        .await
                }
            };
            Ok(result?)
        };
        let (_, values) = frozen("in it", 1, 2, work).await;
        assert_eq!(values, [2, 2]);
    }
}

/// It sends its chunk when it wakes up, which nobody can prevent. But it saves nothing. Before the
/// first chunk it asks whether the part is still its own, with a `beat`.
#[tokio::test(start_paused = true)]
async fn r12_an_owner_that_was_frozen_while_it_was_sending_cannot_save() {
    for doubt in [Doubt::Resend, Doubt::Record] {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let numbers = cx.step("send").read(p.numbers(1..=7)).chunks(3);
            let send = async |items: &[i64], again| p.deliver(items, again).await;
            numbers.send(doubt, send).await?;
            Ok(())
        };
        let (sim, _) = frozen("deliver", 2, 3, work).await;
        let sent = sim.sent();
        let by_a = sent.iter().filter(|sent| sent.process == "a");
        assert_eq!(by_a.count(), 6);
    }
}

/// Two files with two steps each. The first step has a result that the second one writes.
async fn files_with_steps(p: &Process, cx: &Cx<SimTx>) -> Result<()> {
    let files = cx.step("files").parts(async || Ok(vec![10, 20]));
    let each = async |part: Part<SimTx>, file: i64| {
        let read = async |_| p.point("reading").await.map(|()| file + 1);
        let sum: i64 = part.step("read").run(read).await?;
        let write = async |tx: &mut SimTx| {
            p.point("writing").await?;
            tx.upsert("rows", sum, "").await
        };
        Ok(part.step("write").tx(write).await?)
    };
    files.each(2, each).await?;
    Ok(())
}

/// The part and the step inside of it were both taken over.
#[tokio::test(start_paused = true)]
async fn r12_an_owner_that_was_frozen_in_a_step_of_its_part_cannot_save() {
    for point in ["reading", "writing"] {
        let (sim, _) = frozen(point, 1, 2, files_with_steps).await;
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
        assert_eq!(sim.keys("rows").len(), 2);
    }
}

#[test]
fn r12_the_steps_of_a_part_are_done_once_whatever_happens_to_its_owner() {
    let program = async |p| job(p, files_with_steps).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let mut rows = sim.rows("rows");
        rows.sort_by_key(|row| row.key);
        let rows: Vec<_> = rows.iter().map(|row| (row.key, row.writes)).collect();
        assert_eq!(rows, [(11, 1), (21, 1)]);
    });
    explorer.processes(2).pairs(300).run();
}

/// Writes a row in the first step. The second one notes for each of its parts whether that row is
/// there. If it is not `ready`, both are begun side by side, and neither gets anything done.
async fn looks_back(kind: &str, ready: bool, cx: &Cx<SimTx>) -> Result<()> {
    let first = async || {
        let write = async |tx: &mut SimTx| {
            if !ready {
                return Err("not yet".into());
            }
            tx.insert("rows", 1, "").await
        };
        if kind != "fails late" {
            return cx.step("first").tx(write).await;
        }
        let parts = cx.step("first").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, _: i64| {
            part.tx(write).await?;
            Err("it failed after its work".into())
        };
        // The job goes on, because the work is done.
        let _ = parts.each(1, each).await;
        Ok(())
    };
    let second = async || {
        let look = async |tx: &mut SimTx, n: i64| {
            if !ready {
                return Err("not yet".into());
            }
            let is_there = tx.get("rows", 1).await?.is_some();
            tx.insert("seen", n, &is_there.to_string()).await
        };
        let second = cx.step("second");
        if ["whole", "fails late"].contains(&kind) {
            return second.tx(async |tx| look(tx, 1).await).await;
        }
        let each = async |part: Part<SimTx>, n: i64| {
            let work = async |tx: &mut SimTx| look(tx, n).await;
            match kind {
                "parts" => part.tx(work).await?,
                _ => part.step("look").tx(work).await?,
            }
            Ok(())
        };
        let parts = second.parts(async || Ok(vec![1, 2]));
        parts.each(1, each).await.map(|_| ())
    };
    if ready {
        first().await?;
        second().await?;
    } else {
        let (first, second) = tokio::join!(first(), second());
        first?;
        second?;
    }
    Ok(())
}

/// The first start leaves both steps begun, so that the second one does not have to split them. That
/// one does the first step, and a failover takes this away again wherever it is by then.
#[tokio::test(start_paused = true)]
async fn r12_no_part_is_worked_on_after_a_step_before_it_got_lost() {
    for kind in ["whole", "parts", "steps", "fails late"] {
        let left = async || {
            let sim = Sim::new(1);
            let work = async |_: &Process, cx: &Cx<SimTx>| looks_back(kind, false, cx).await;
            start(&sim.process("a"), work).await.error();
            assert_eq!(sim.steps().len(), if kind == "steps" { 4 } else { 2 });
            sim
        };
        let work = async |_: &Process, cx: &Cx<SimTx>| looks_back(kind, true, cx).await;
        let whole = left().await.process("b");
        start(&whole, work).await.completed();
        let points = whole.points();
        // After an error the job can only trust in the first step if it has seen it done. It has the part,
        // hears that the step is done, and then takes the next one.
        let mut takes = (1..=points.len()).filter(|at| points[at - 1].name == "take");
        let first = match kind {
            "fails late" => takes.nth(2).expect("there are three"),
            _ => 1,
        };
        for (at, lost) in (first..=points.len()).flat_map(|at| (1..=5).map(move |lost| (at, lost)))
        {
            let sim = left().await;
            let b = sim.process("b").at(at, Fault::Failover(lost));
            // It may fail, and then the next one has to carry on.
            start(&b, work).await;
            start(&sim.process("c"), work).await.completed();
            for row in sim.rows("seen") {
                let point = points[at - 1].name;
                assert_eq!(
                    (row.value.as_str(), row.writes),
                    ("true", 1),
                    "{kind}, {lost} commits lost at {point}, point {at}: {}",
                    sim.log()
                );
            }
        }
    }
}

/// The second chunk is lost while the third one is made. Without a look at the last one saved, the
/// items 4 to 6 would be missing in the end.
#[tokio::test(start_paused = true)]
async fn r12_a_chunk_that_does_not_follow_the_last_one_saved_is_not_saved() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("writing", 3, Fault::Failover(1));
    start(&a, load).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    assert_eq!(sim.parts()[0].counts.written, 7);
    assert!(sim.elapsed() < AT_ONCE, "it takes the part back at once");
}

/// Its lease has run out, but the owner number is still the one it has.
#[tokio::test(start_paused = true)]
async fn r12_an_owner_that_nobody_replaced_goes_on_after_its_lease() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("writing", 2, Fault::FreezeBefore(50));
    let owner = async {
        sleep(LEASE).await;
        sim.leases()[0].owner
    };
    let (end, owner) = tokio::join!(start(&a, load), owner);
    end.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(sim.parts()[0].owner, owner);
    assert!(sim.elapsed() < Duration::from_secs(50) + AT_ONCE);
}

/// `a` wakes up when `b` has the part, and its function fails. Of all its questions whether the part is still its own only one gets an answer: one
/// of the heartbeat, or one of the step that wants to know whether this is why the function has failed. Either is enough.
#[tokio::test(start_paused = true)]
async fn r12_it_does_not_matter_who_hears_that_a_part_is_lost() {
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let number = cx.step("number").run(async |_| {
            p.point("in it").await?;
            p.point("broken").await?;
            sleep(Duration::from_secs(100)).await;
            Ok(7)
        });
        Ok(number.await?)
    };
    // The beats with these numbers fail.
    let run = async |failing: &[usize]| {
        let sim = Sim::new(1);
        let a = sim.process("a").on("in it", 1, Fault::FreezeBefore(40));
        let a = a.on("broken", 1, Fault::FailBefore(Cause::Other));
        let fail = |a: Process, nth: &usize| a.on("beat", *nth, Fault::FailBefore(Cause::Passing));
        let a = failing.iter().fold(a, fail);
        let job = Job::new("job", "1").patience(Duration::from_secs(20));
        let b = sim.process("b");
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await.completed();
        };
        let (end, ()) = tokio::join!(a.live(a.job(job, async |cx| work(&a, &cx).await)), later);
        let points = a.points().into_iter();
        let beats = points.filter(|point| point.name == "beat").count();
        (end.expect("nothing kills it"), beats, sim.log())
    };
    let (end, beats, _) = run(&Vec::from_iter(2..100)).await;
    let error = end.expect_err("nobody can know");
    assert!(error.to_string().contains("number"), "{error}");
    assert!(beats > 10, "{beats}");
    for answered in 2..=beats {
        let failing = (2..=beats).filter(|nth| *nth != answered);
        let (end, _, log) = run(&Vec::from_iter(failing)).await;
        match end {
            Ok(report) => assert_eq!(report.value, 7),
            Err(error) => panic!("beat {answered} of {beats}: {error}\n{log}"),
        }
    }
}

/// Two processes, and everything that makes one of them lose its part or its last chunks.
#[test]
fn r12_every_chunk_is_saved_once_whatever_happens_to_its_owner() {
    let program = async |p| job(p, load).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let rows = sim.rows("rows");
        assert!(
            rows.iter()
                .map(|row| (row.key, row.writes))
                .eq((1..=7).map(|n| (n, 1)))
        );
        assert_eq!(sim.parts()[0].counts.written, 7);
    });
    let faults = [
        Fault::DieBefore,
        Fault::DieAfter,
        Fault::FreezeBefore(50),
        Fault::FreezeAfter(50),
        Fault::Failover(1),
        Fault::Failover(3),
        Fault::Outage(45),
    ];
    explorer.faults(faults).processes(2).run();
}

// ----- R13 -----

/// What a function of the job does that kills its process, such as one that uses up the memory.
async fn kill(p: &Process) -> Result<()> {
    p.kill();
    pending().await
}

/// Starts a new process whenever one was killed, until one comes to an end by itself. Returns how
/// many were killed before.
async fn insist<T>(
    sim: &Sim,
    work: impl AsyncFn(&Process, &Cx<SimTx>) -> Result<T>,
) -> (usize, Result<Report<T>, Error>)
where
    T: Serialize + DeserializeOwned,
{
    let mut killed = 0;
    loop {
        match start(&sim.process("p"), &work).await {
            End::Died => killed += 1,
            End::Returned(result) => return (killed, result),
        }
    }
}

/// Three files, one after the other. The second one kills every process that works on it.
async fn second_file_kills(p: &Process, cx: &Cx<SimTx>) -> Result<()> {
    let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
    let each = async |part: Part<SimTx>, file: i64| {
        if file == 2 {
            kill(p).await?;
        }
        Ok(part
            .tx(async |tx| tx.upsert("files", file, "").await)
            .await?)
    };
    files.each(1, each).await?;
    Ok(())
}

/// That the second file was given up and the two others are done.
#[track_caller]
fn is_given_up(sim: &Sim, error: &Error) {
    assert_eq!(error.kind(), ErrorKind::GivenUp, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("`files`") && message.contains("part 1"),
        "{message}"
    );
    let mut rows = sim.rows("files");
    rows.sort_by_key(|row| row.key);
    let rows: Vec<_> = rows.iter().map(|row| (row.key, row.writes)).collect();
    assert_eq!(rows, [(1, 1), (3, 1)]);
}

#[tokio::test(start_paused = true)]
async fn r13_a_part_that_kills_every_process_is_given_up_after_5_and_the_others_are_done() {
    let sim = Sim::new(1);
    let (killed, result) = insist(&sim, second_file_kills).await;
    assert_eq!(killed, 5);
    is_given_up(&sim, &result.unwrap_err());
}

#[tokio::test(start_paused = true)]
async fn r13_later_starts_leave_the_part_alone_until_it_is_unblocked() {
    let sim = Sim::new(1);
    insist(&sim, second_file_kills).await.1.unwrap_err();
    let given_up = sim.elapsed();
    for _ in 0..2 {
        let (killed, result) = insist(&sim, second_file_kills).await;
        assert_eq!(killed, 0);
        is_given_up(&sim, &result.unwrap_err());
    }
    assert!(sim.elapsed() - given_up < AT_ONCE);

    // It has 5 more owners then.
    sim.unblock("job", "1").await.unwrap();
    let (killed, result) = insist(&sim, second_file_kills).await;
    assert_eq!(killed, 5);
    is_given_up(&sim, &result.unwrap_err());

    // This is what `unblock` is for: the program was corrected.
    sim.unblock("job", "1").await.unwrap();
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![])).await;
    start(&sim.process("corrected"), work).await.completed();
    assert_eq!(sim.keys("files"), [1, 3, 2]);
}

/// Three processes at the same time, each of them started again whenever it was killed.
#[tokio::test(start_paused = true)]
async fn r13_several_processes_give_up_the_same_part() {
    for seed in 1..=10 {
        let sim = Sim::new(seed);
        let insist = || insist(&sim, second_file_kills);
        let (a, b, c) = tokio::join!(insist(), insist(), insist());
        assert_eq!(a.0 + b.0 + c.0, 5, "seed {seed}");
        for (_, result) in [a, b, c] {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::GivenUp, "seed {seed}: {error}");
            is_given_up(&sim, &error);
        }
    }
}

/// The other workers of a process die with it. They are done with their parts by then.
#[tokio::test(start_paused = true)]
async fn r13_a_process_with_several_workers_gives_up_the_part_that_kills_it() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
        let each = async |part: Part<SimTx>, file: i64| {
            if file == 2 {
                sleep(Duration::from_secs(1)).await;
                kill(p).await?;
            }
            Ok(part
                .tx(async |tx| tx.upsert("files", file, "").await)
                .await?)
        };
        files.each(3, each).await?;
        Ok(())
    };
    let (killed, result) = insist(&sim, work).await;
    assert_eq!(killed, 5);
    is_given_up(&sim, &result.unwrap_err());
}

/// A step that is not split has one part, and the same happens to it.
#[tokio::test(start_paused = true)]
async fn r13_a_step_that_kills_every_process_is_given_up() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let step = cx.step("large");
        Ok(step.run(async |_| kill(p).await).await?)
    };
    let (killed, result) = insist(&sim, work).await;
    let error = result.unwrap_err();
    assert_eq!((killed, error.kind()), (5, ErrorKind::GivenUp), "{error}");
    assert!(error.to_string().contains("`large`"), "{error}");
}

/// How long the lease of each owner was, in seconds. Each of them works for some time, dies, and
/// is replaced at once.
async fn leases(work: Duration) -> Vec<u64> {
    let sim = Sim::new(1);
    let died = RefCell::new(vec![]);
    let next = RefCell::new(vec![]);
    let kills = async |p: &Process, cx: &Cx<SimTx>| {
        let kill = async |_| {
            next.borrow_mut().push(sim.elapsed());
            sleep(work).await;
            died.borrow_mut().push(sim.elapsed());
            kill(p).await
        };
        Ok(cx.step("kills").run(kill).await?)
    };
    insist(&sim, kills).await.1.unwrap_err();
    next.borrow_mut().push(sim.elapsed());
    let (died, next) = (died.into_inner(), next.into_inner());
    let waited = died.iter().zip(&next[1..]);
    waited
        .map(|(died, next)| (*next - *died).as_secs())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn r13_each_lease_is_twice_as_long_as_the_one_before() {
    assert_eq!(leases(Duration::ZERO).await, [30, 60, 120, 240, 480]);
}

/// The owners live for ten minutes. How much is left of a lease then depends on when it was renewed
/// last, but the lease was renewed with its own length.
#[tokio::test(start_paused = true)]
async fn r13_a_longer_lease_stays_longer_when_it_is_renewed() {
    let leases = leases(Duration::from_secs(600)).await;
    for (secs, length) in leases.iter().zip([30, 60, 120, 240, 480]) {
        assert!((length / 2..=length + 2).contains(secs), "{leases:?}");
    }
}

/// The first owner of the first file vanished, so the others come first in the next start.
#[tokio::test(start_paused = true)]
async fn r13_the_part_that_lost_the_fewest_owners_is_taken_first() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![1, 2, 3])).await;
    let a = sim.process("a").on("writing", 1, Fault::DieBefore);
    assert!(start(&a, work).await.died());
    sleep(LEASE).await;
    start(&sim.process("b"), work).await.completed();
    assert_eq!(sim.keys("files"), [2, 3, 1]);
}

#[tokio::test(start_paused = true)]
async fn r13_an_owner_that_ends_with_an_error_did_not_vanish() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, async || Ok(vec![1])).await;
    for _ in 0..10 {
        let a = sim
            .process("a")
            .on("writing", 1, Fault::FailBefore(Cause::Other));
        let kind = start(&a, work).await.error().kind();
        assert_ne!(kind, ErrorKind::GivenUp);
    }
    start(&sim.process("b"), work).await.completed();
    // None of them had to wait for a lease.
    assert!(sim.elapsed() < AT_ONCE);
}

/// Every process saves one chunk and dies in the next one.
#[tokio::test(start_paused = true)]
async fn r13_a_chunk_that_is_saved_sets_the_count_back() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let numbers = cx.step("load").read(p.numbers(1..=10)).chunks(1);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            if times(p, "writing") == 1 {
                kill(p).await?;
            }
            p.point("writing").await?;
            tx.upsert("rows", items[0], "").await
        };
        numbers.write(write).await?;
        Ok(())
    };
    let (killed, result) = insist(&sim, work).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(killed, 9);
    // So the leases do not get longer, either.
    assert!(sim.elapsed() < 9 * LEASE + 9 * AT_ONCE);
}

/// The same for a part with steps of its own: every process gets one of them done.
#[tokio::test(start_paused = true)]
async fn r13_a_step_inside_of_a_part_that_is_done_sets_the_count_back() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![()]));
        let each = async |part: Part<SimTx>, ()| {
            for n in 1..=10 {
                let work = async |tx: &mut SimTx| {
                    if times(p, "writing") == 1 {
                        kill(p).await?;
                    }
                    p.point("writing").await?;
                    tx.upsert("rows", n, "").await
                };
                part.step(format!("step {n}")).tx(work).await?;
            }
            Ok(())
        };
        files.each(1, each).await?;
        Ok(())
    };
    let (killed, result) = insist(&sim, work).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(killed, 9);
}

// ----- R14 -----

/// An error with everything that caused it.
fn whole(error: &Error) -> String {
    let mut causes = successors(Some(error as &dyn StdError), |e| (*e).source());
    let first = causes.next().map(ToString::to_string).unwrap_or_default();
    causes.fold(first, |text, cause| format!("{text}: {cause}"))
}

/// Three files, of which some are broken in this start. Returns the files the function was called
/// for as well.
async fn read(sim: &Sim, at_once: usize, broken: &[i64]) -> (Vec<i64>, Result<Report<()>, Error>) {
    let calls = RefCell::new(vec![]);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
        let each = async |part: Part<SimTx>, file: i64| {
            calls.borrow_mut().push(file);
            if broken.contains(&file) {
                return Err(format!("file {file} is broken").into());
            }
            Ok(part
                .tx(async |tx| tx.upsert("files", file, "").await)
                .await?)
        };
        files.each(at_once, each).await?;
        Ok(())
    };
    let result = match start(&sim.process("p"), work).await {
        End::Returned(result) => result,
        End::Died => unreachable!("it has no fault"),
    };
    (calls.into_inner(), result)
}

#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_does_not_stop_the_others() {
    let sim = Sim::new(1);
    let (_, result) = read(&sim, 1, &[1]).await;
    result.unwrap_err();
    assert_eq!(sim.keys("files"), [2, 3]);
}

/// The part fails while a step inside of another one is at work.
#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_does_not_stop_a_step_in_another_one() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let each = async |part: Part<SimTx>, secs: u64| {
            let work = async |_| {
                calls.set(calls.get() + 1);
                takes(Duration::from_secs(secs)).await
            };
            part.step("inside").run(work).await?;
            match secs {
                1 => Err("it broke".into()),
                _ => Ok(()),
            }
        };
        let files = cx.step("files").parts(async || Ok(vec![1, 5]));
        files.each(2, each).await?;
        Ok(())
    };
    start(&sim.process("a"), work).await.error();
    assert_eq!(calls.get(), 2, "{}", sim.log());
}

#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_is_not_taken_again_in_the_same_start() {
    for at_once in 1..=4 {
        let sim = Sim::new(1);
        let (mut calls, result) = read(&sim, at_once, &[1, 3]).await;
        result.unwrap_err();
        calls.sort();
        assert_eq!(calls, [1, 2, 3], "{at_once} at once");
    }
}

/// The job comes to the step once more. The function for the first file has ended its transaction, so it is not called
/// again (R20). But the others can be done now.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_is_not_called_again_does_not_stop_the_others() {
    for at_once in 1..=4 {
        let sim = Sim::new(1);
        let calls = RefCell::new(vec![]);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let each = async |part: Part<SimTx>, file: i64| {
                calls.borrow_mut().push(file);
                let is_first = calls.borrow().iter().filter(|f| **f == file).count() == 1;
                let row = async |tx: &mut SimTx| {
                    tx.upsert("files", file, "").await?;
                    match (file, is_first) {
                        (1, _) => tx.commit().await,
                        (_, true) => Err("it is broken here".into()),
                        (_, false) => Ok(()),
                    }
                };
                Ok(part.tx(row).await?)
            };
            let files = async || {
                let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
                files.each(at_once, each).await
            };
            files().await.unwrap_err();
            files().await?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        let text = whole(&error);
        let mut calls = calls.take();
        calls.sort();
        assert_eq!(calls, [1, 2, 2, 3, 3], "{at_once} at once: {text}");
        let mut files = sim.keys("files");
        files.sort();
        assert_eq!(files, [1, 2, 3], "{at_once} at once: {text}");
        for part in [
            "part 0",
            "does not call its function again",
            "ended the transaction",
        ] {
            assert!(text.contains(part), "{part} is not in: {text}");
        }
    }
}

/// `b` works on the first file for a while. One worker of `a` waits for it, and meanwhile the other
/// one fails with the second file. `b` does it later.
#[tokio::test(start_paused = true)]
async fn r14_a_worker_that_waits_does_not_take_a_part_that_failed_beside_it() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>, breaks: bool| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, file: i64| {
            p.point("called").await?;
            if breaks {
                sleep(Duration::from_secs(5)).await;
                return Err("it is broken here".into());
            }
            sleep(Duration::from_secs(20)).await;
            let row = async |tx: &mut SimTx| tx.upsert("files", file, "").await;
            Ok(part.tx(row).await?)
        };
        files.each(2 - usize::from(!breaks), each).await?;
        Ok(())
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(1)).await;
        start(&a, async |p, cx| work(p, cx, true).await).await
    };
    let (b, ended) = tokio::join!(start(&b, async |p, cx| work(p, cx, false).await), later);
    b.completed();
    // Everything is done in the end, so there is nothing to report.
    ended.completed();
    assert_eq!((times(&a, "called"), sim.keys("files")), (1, vec![1, 2]));
}

/// All workers meet the same error, and it is named once.
#[tokio::test(start_paused = true)]
async fn r14_an_error_that_all_workers_met_is_named_once() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok((1..=8).collect()));
        let each = async |part: Part<SimTx>, file: i64| {
            sleep(Duration::from_secs(1)).await;
            let row = async |tx: &mut SimTx| tx.upsert("files", file, "").await;
            part.tx(row).await?;
            if file == 4 {
                p.sim().abandon("job", "1").await?;
            }
            Ok(())
        };
        files.each(4, each).await?;
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(error.kind(), ErrorKind::Abandoned, "{error}");
    let text = whole(&error);
    assert_eq!(text.matches("is not open any more").count(), 1, "{text}");
}

#[tokio::test(start_paused = true)]
async fn r14_the_next_start_works_on_the_failed_parts_only() {
    let sim = Sim::new(1);
    read(&sim, 1, &[1, 3]).await.1.unwrap_err();
    let (calls, result) = read(&sim, 1, &[]).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(calls, [1, 3]);
    assert!(sim.rows("files").iter().all(|row| row.writes == 1));
}

/// One is an error of the job, and the other one an error of the engine.
#[tokio::test(start_paused = true)]
async fn r14_a_step_fails_with_all_the_errors_of_its_parts() {
    for at_once in [1, 3] {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
            let each = async |part: Part<SimTx>, file: i64| match file {
                1 => Err("the first file is broken".into()),
                2 => Ok(part.run(async |_| pending().await).await?),
                _ => Ok(part
                    .tx(async |tx| tx.upsert("files", file, "").await)
                    .await?),
            };
            files.each(at_once, each).await?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(sim.keys("files"), [3]);
        let failure = sim.starts()[0].failure.clone().unwrap();
        for text in [whole(&error), failure] {
            for part in ["part 0", "file is broken", "part 1", "nothing was saved"] {
                assert!(text.contains(part), "{part} is not in: {text}");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_is_named_next_to_one_that_was_given_up() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |_: Part<SimTx>, file: i64| match file {
            1 => Err("the first file is broken".into()),
            _ => kill(p).await,
        };
        files.each(1, each).await?;
        Ok(())
    };
    let (killed, result) = insist(&sim, work).await;
    assert_eq!(killed, 5);
    let text = whole(&result.unwrap_err());
    for part in ["part 0", "file is broken", "part 1", "vanished"] {
        assert!(text.contains(part), "{part} is not in: {text}");
    }
}

/// `a` still works on the second file when `b` takes the first one.
#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_is_given_back_at_once() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, file: i64| {
            if file == 1 {
                p.point("first file").await?;
            } else {
                sleep(Duration::from_secs(1000)).await;
            }
            Ok(part
                .tx(async |tx| tx.upsert("files", file, "").await)
                .await?)
        };
        files.each(1, each).await?;
        Ok(())
    };
    let fault = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("first file", 1, fault);
    let b = sim.process("b");
    let later = async {
        sleep(Duration::from_secs(1)).await;
        let look = async {
            sleep(AT_ONCE).await;
            assert_eq!(sim.keys("files"), [1]);
        };
        tokio::join!(start(&b, work), look).0
    };
    let (_, b) = tokio::join!(start(&a, work), later);
    b.completed();
}

/// The first call that gives the part back does not get through.
#[tokio::test(start_paused = true)]
async fn r14_a_failed_part_is_given_back_at_the_second_try() {
    let sim = Sim::new(1);
    let lost = Fault::FailBefore(Cause::Passing);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |_: Part<SimTx>, file: i64| {
            if file == 1 {
                return Err("it is broken".into());
            }
            assert!(sim.leases().iter().any(|l| l.part == 0 && l.owner == 0));
            Err("it is broken, too".into())
        };
        files.each(1, each).await?;
        Ok(())
    };
    let a = sim.process("a").on("release", 1, lost);
    let text = whole(&start(&a, work).await.error());
    assert!(text.contains("it is broken, too"), "{text}");
}

/// The part is done, so no later start would come to it again and find the error.
#[tokio::test(start_paused = true)]
async fn r14_an_error_after_the_work_of_a_part_is_not_lost() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, file: i64| {
            part.tx(async |tx| tx.upsert("files", file, "").await)
                .await?;
            Err("the file could not be moved away".into())
        };
        files.each(1, each).await?;
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    assert!(whole(&error).contains("could not be moved away"), "{error}");
}

/// No later start comes to these files again, so this one names all of them. The files that were not
/// loaded come again.
#[tokio::test(start_paused = true)]
async fn r14_every_part_with_an_error_after_its_work_is_named() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok((0..35).collect()));
        let each = async |part: Part<SimTx>, file: i64| {
            if file < 12 {
                return Err(format!("file {file} cannot be read").into());
            }
            part.tx(async |tx| tx.insert("files", file, "").await)
                .await?;
            Err(format!("file {file} was not moved").into())
        };
        files.each(1, each).await?;
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    let row = sim.starts()[0].failure.clone().unwrap();
    for text in [whole(&error), row] {
        for file in 12..35 {
            let name = format!("file {file} was not moved");
            assert!(text.contains(&name), "{name} is not in: {text}");
        }
        assert!(text.contains("and 2 more"), "{text}");
    }
}

/// `a` is frozen in the last save of its part until `b` has it. When `a` wakes up, its heartbeat can hear of this
/// before the save does. The function has nothing to do any more, whatever it makes of the error.
#[tokio::test(start_paused = true)]
async fn r11_a_function_that_has_lost_its_part_in_the_last_save_does_not_go_on() {
    for (millis, seed) in [0, 9_900]
        .into_iter()
        .flat_map(|m| (0..100).map(move |s| (m, s)))
    {
        let sim = Sim::new(seed);
        let went_on = Cell::new(false);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                let load = async |tx: &mut SimTx| {
                    sleep(Duration::from_millis(millis)).await;
                    tx.upsert("files", file, "").await
                };
                if let Err(e) = part.tx(load).await {
                    sleep(AT_ONCE).await;
                    went_on.set(true);
                    return Err(e.into());
                }
                Ok(())
            };
            files.each(1, each).await?;
            Ok(())
        };
        let a = sim.process("a").on("commit", 1, Fault::FreezeBefore(29));
        let b = sim.process("b");
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await
        };
        let (a, b) = tokio::join!(start(&a, work), later);
        a.completed();
        b.completed();
        assert!(!went_on.get(), "seed {seed}, {millis} ms");
    }
}

/// `b` gets the part around first, and until it comes to the step inside, `a` still has the part of that. What `a`
/// saves for it counts, so its function is not cut off before it hears of that.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_got_lost_waits_for_a_save_inside_of_it() {
    for seed in 0..20 {
        let sim = Sim::new(seed);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let folders = cx.step("folders").parts(async || Ok(vec![1]));
            let each = async |folder: Part<SimTx>, _: i64| {
                p.point("folder").await?;
                let files = folder.step("files").parts(async || Ok(vec![1]));
                let each = async |part: Part<SimTx>, file: i64| {
                    let load = async |tx: &mut SimTx| {
                        p.point("file").await?;
                        tx.insert("files", file, "").await
                    };
                    part.tx(load).await?;
                    Ok(())
                };
                files.each(1, each).await?;
                Ok(())
            };
            folders.each(1, each).await?;
            Ok(())
        };
        let in_flight = Fault::InFlight {
            secs: 5,
            lands: true,
            error: false,
        };
        let a = sim.process("a").on("file", 1, Fault::FreezeBefore(40));
        // The heartbeat only hears of it when the commit is on its way.
        let a = a.on("beat", 2, Fault::FailBefore(Cause::Passing));
        let a = a.on("commit", 1, in_flight);
        let b = sim.process("b").on("folder", 1, Fault::FreezeBefore(20));
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await
        };
        let (a, b) = tokio::join!(start(&a, work), later);
        a.completed();
        b.completed();
        assert_eq!(sim.keys("files"), [1]);
    }
}

/// The same when another step inside of the part begins in the meantime. It does not get in the way of the save, whether
/// it finds out itself that the part is lost or the heartbeat was quicker.
#[tokio::test(start_paused = true)]
async fn r14_a_step_beside_a_save_inside_of_a_lost_part_does_not_end_it() {
    for (seed, millis) in (0..5).flat_map(|s| (40_500..45_000).step_by(500).map(move |m| (s, m))) {
        let sim = Sim::new(seed);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let folders = cx.step("folders").parts(async || Ok(vec![1]));
            let each = async |folder: Part<SimTx>, _: i64| {
                p.point("folder").await?;
                let files = folder.step("files").parts(async || Ok(vec![1]));
                let each = async |part: Part<SimTx>, file: i64| {
                    let load = async |tx: &mut SimTx| {
                        p.point("file").await?;
                        tx.insert("files", file, "").await
                    };
                    part.tx(load).await?;
                    Ok(())
                };
                let beside = async {
                    sleep(Duration::from_millis(millis)).await;
                    folder.step("beside").run(async |_| Ok(())).await
                };
                tokio::try_join!(files.each(1, each), beside)?;
                Ok(())
            };
            folders.each(1, each).await?;
            Ok(())
        };
        let in_flight = Fault::InFlight {
            secs: 5,
            lands: true,
            error: false,
        };
        let a = sim.process("a").on("file", 1, Fault::FreezeBefore(40));
        let a = a.on("beat", 2, Fault::FailBefore(Cause::Passing));
        let a = a.on("commit", 1, in_flight);
        let b = sim.process("b").on("folder", 1, Fault::FreezeBefore(20));
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await
        };
        let (a, b) = tokio::join!(start(&a, work), later);
        for end in [a, b] {
            let End::Returned(Ok(_)) = end else {
                panic!("{millis} ms: {end:?}\n{}", sim.log());
            };
        }
        assert_eq!(sim.keys("files"), [1]);
    }
}

/// Another step inside of the part has a file left when the heartbeat hears at 43 seconds that the part is lost. The answer
/// to `take` is on its way then, or it is asked for later. The new owner of the part does the file, and does not have to wait
/// for the save.
#[tokio::test(start_paused = true)]
async fn r12_nothing_is_begun_inside_of_a_part_that_is_known_to_be_lost() {
    for secs in [42, 44] {
        let sim = Sim::new(1);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let folders = cx.step("folders").parts(async || Ok(vec![1]));
            let each = async |folder: Part<SimTx>, _: i64| {
                p.point("folder").await?;
                let save = async |tx: &mut SimTx| {
                    p.point("saving").await?;
                    tx.insert("rows", 1, "").await
                };
                let save = folder.step("save").tx(save);
                let files = folder.step("files").parts(async || Ok(vec![1, 2]));
                let each = async |part: Part<SimTx>, file: i64| {
                    p.point(["first", "second"][file as usize - 1]).await?;
                    let secs = if file == 1 { secs } else { 0 };
                    let work = async |_| {
                        sleep(Duration::from_secs(secs)).await;
                        Ok(())
                    };
                    Ok(part.run(work).await?)
                };
                tokio::try_join!(save, files.each(1, each))?;
                Ok(())
            };
            folders.each(1, each).await?;
            Ok(())
        };
        let in_flight = Fault::InFlight {
            secs: 5,
            lands: true,
            error: false,
        };
        let a = sim.process("a").on("saving", 1, Fault::FreezeBefore(40));
        let a = a.on("beat", 2, Fault::FailBefore(Cause::Passing));
        let a = a.on("commit", 1, in_flight).on("take", 7, Fault::Late(2));
        let b = sim.process("b").on("folder", 1, Fault::FreezeBefore(20));
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await
        };
        let (first, second) = tokio::join!(start(&a, work), later);
        for end in [first, second] {
            let End::Returned(Ok(_)) = end else {
                panic!("{secs} s: {end:?}\n{}", sim.log());
            };
        }
        let count = |p: &Process, name| p.points().iter().filter(|p| p.name == name).count();
        let (takes, text) = (count(&a, "take"), format!("{secs} s\n{}", sim.log()));
        assert_eq!((count(&a, "second"), count(&b, "second")), (0, 1), "{text}");
        assert!(takes < 10, "{takes} times, {text}");
        assert_eq!(sim.keys("rows"), [1]);
    }
}

/// The heartbeat can meet the last save of a part on its way. Then the part is not there any more, but
/// because it is done.
#[tokio::test(start_paused = true)]
async fn r14_a_heartbeat_does_not_cut_off_what_comes_after_the_work_of_a_part() {
    for (millis, seed) in (9_970..10_000).flat_map(|m| (1..=20).map(move |s| (m, s))) {
        let sim = Sim::new(seed);
        let moved = Cell::new(false);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                let load = async |tx: &mut SimTx| {
                    sleep(Duration::from_millis(millis)).await;
                    tx.insert("files", file, "").await
                };
                part.tx(load).await?;
                sleep(Duration::from_secs(1)).await;
                moved.set(true);
                Ok(())
            };
            files.each(1, each).await?;
            Ok(())
        };
        start(&sim.process("a"), work).await.completed();
        assert!(moved.get(), "the file was not moved after {millis} ms");
    }
}

/// The part is done, but the database is away so long that this start gives up before it knows. If it
/// comes back a moment later, the step looks as if nothing was left to do.
#[tokio::test(start_paused = true)]
async fn r14_a_start_fails_when_it_cannot_find_out_whether_a_part_is_done() {
    let mut told = 0;
    for millis in 119_900..120_100 {
        let sim = Sim::new(millis);
        let moved = Cell::new(false);
        let program = async |p: Process| {
            let job = Job::new("job", "1").patience(Duration::from_millis(millis));
            p.job(job, async |cx| {
                let files = cx.step("files").parts(async || Ok(vec![1]));
                let each = async |part: Part<SimTx>, file: i64| {
                    part.tx(async |tx| tx.insert("files", file, "").await)
                        .await?;
                    moved.set(true);
                    Ok(())
                };
                files.each(1, each).await?;
                Ok(())
            })
            .await
        };
        let a = sim.process("a");
        let a = a.on("commit", 1, Fault::FailAfter(Cause::Passing));
        let a = a.on("settle", 1, Fault::Outage(120));
        match a.start(program).await {
            End::Returned(Ok(_)) => assert!(moved.get(), "nobody hears of it: {}", sim.log()),
            End::Returned(Err(error)) => {
                assert_eq!(error.kind(), ErrorKind::Unavailable, "{error}");
                assert!(!moved.get());
                told += 1;
            }
            End::Died => panic!("nothing kills it"),
        }
        assert_eq!(sim.keys("files"), [1]);
    }
    assert!((1..200).contains(&told), "{told} of 200 have failed");
}

/// The file is loaded, but it cannot be moved away. The job tries the step again.
#[tokio::test(start_paused = true)]
async fn r14_a_step_can_be_tried_again_after_an_error_that_came_after_the_work() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let load = async || {
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                part.tx(async |tx| tx.insert("files", file, "").await)
                    .await?;
                Err("the file could not be moved away".into())
            };
            files.each(1, each).await
        };
        let error = load().await.unwrap_err();
        assert!(whole(&error).contains("could not be moved away"));
        // The part is done, so its function is not called again.
        load().await?;
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
}

/// A folder with a file in it, both of them parts. `a` loads the file and is then frozen for longer
/// than a lease. `b` finds the file loaded and finishes the folder. What `a` does after that says
/// `after`.
async fn frozen_before_it_moves_a_file(
    after: impl AsyncFn(&Process) -> Result<()>,
) -> (Sim, End<Report<()>>) {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let folders = cx.step("folders").parts(async || Ok(vec![1]));
        let each = async |folder: Part<SimTx>, _: i64| {
            let files = folder.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                part.tx(async |tx| tx.insert("files", file, "").await)
                    .await?;
                p.point("moving").await?;
                after(p).await
            };
            files.each(1, each).await?;
            Ok(())
        };
        folders.each(1, each).await?;
        Ok(())
    };
    let a = sim.process("a").on("moving", 1, Fault::FreezeBefore(100));
    let b = sim.process("b");
    let later = async {
        sleep(Duration::from_secs(1)).await;
        start(&b, work).await.completed();
        assert_eq!(times(&b, "moving"), 0);
    };
    let (end, ()) = tokio::join!(start(&a, work), later);
    (sim, end)
}

/// Another process has finished the folder meanwhile, but nobody else can say this.
#[tokio::test(start_paused = true)]
async fn r14_an_error_after_the_work_of_an_inner_part_is_not_lost() {
    let work = async |_: &Process| Err("the file could not be moved away".into());
    let (_, end) = frozen_before_it_moves_a_file(work).await;
    let text = whole(&end.error());
    assert!(text.contains("could not be moved away"), "{text}");
}

/// The folder belongs to another process, so the function of the file in it is dropped.
#[tokio::test(start_paused = true)]
async fn r14_a_function_that_is_cut_off_after_the_work_of_its_part_is_named() {
    let work = async |p: &Process| {
        sleep(Duration::from_secs(10)).await;
        p.deliver(&[1], false).await?;
        Ok(())
    };
    let (sim, end) = frozen_before_it_moves_a_file(work).await;
    let error = end.error();
    let text = "step `folders[0] > files`, part 0 is done, but its function was cut off after that";
    assert_eq!(
        (error.kind(), whole(&error).as_str()),
        (ErrorKind::Unfinished, text)
    );
    assert!(sim.sent().is_empty() && sim.completed());
}

/// `a` is frozen while it commits the file. When it wakes up, it hears that the folder belongs to
/// another process, and that the file was committed, one a moment after the other.
#[tokio::test(start_paused = true)]
async fn r14_a_function_that_was_cut_off_is_named_although_its_commit_was_on_its_way() {
    for seed in 1..=40 {
        let sim = Sim::new(seed);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let folders = cx.step("folders").parts(async || Ok(vec![1]));
            let each = async |folder: Part<SimTx>, _: i64| {
                let files = folder.step("files").parts(async || Ok(vec![1]));
                let each = async |part: Part<SimTx>, file: i64| {
                    part.tx(async |tx| tx.insert("files", file, "").await)
                        .await?;
                    p.deliver(&[file], false).await?;
                    Ok(())
                };
                files.each(1, each).await?;
                Ok(())
            };
            folders.each(1, each).await?;
            Ok(())
        };
        let a = sim.process("a").on("commit", 1, Fault::FreezeBefore(35));
        let b = sim.process("b");
        let later = async {
            sleep(Duration::from_secs(1)).await;
            start(&b, work).await
        };
        let (a, b) = tokio::join!(start(&a, work), later);
        assert_eq!(sim.rows("files").len(), 1, "{}", sim.log());
        let part = "step `folders[0] > files`, part 0";
        let named = [a, b].iter().any(|end| match end {
            End::Returned(Err(error)) => ["is", "may be"].iter().any(|how| {
                let text = format!("{part} {how} done, but its function was cut off after that");
                whole(error).contains(&text)
            }),
            _ => false,
        });
        match sim.sent().len() {
            0 => assert!(named, "{}", sim.log()),
            sent => assert_eq!(sent, 1, "{}", sim.log()),
        }
    }
}

/// A step with one file, which is written and then sent. The job gives the step up after 5 seconds, and
/// may try it once more.
async fn gives_a_file_up(p: &Process, cx: &Cx<SimTx>, tries: usize) -> Result<()> {
    for _ in 0..tries {
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, file: i64| {
            part.tx(async |tx| tx.insert("files", file, "").await)
                .await?;
            p.deliver(&[file], false).await
        };
        if let Ok(done) = timeout(Duration::from_secs(5), files.each(1, each)).await {
            done?;
            break;
        }
    }
    Ok(())
}

/// The commit arrives, and nobody hears of it. The part is done, so no start will ever send the file.
#[tokio::test(start_paused = true)]
async fn r14_a_function_that_is_cut_off_before_it_hears_of_its_commit_is_named() {
    for tries in [1, 2] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 1, Fault::HangAfter);
        let work = async |p: &Process, cx: &Cx<SimTx>| gives_a_file_up(p, cx, tries).await;
        let error = start(&a, work).await.error();
        let text = "step `files`, part 0 may be done, but its function was cut off after that";
        assert_eq!(
            (error.kind(), whole(&error).as_str()),
            (ErrorKind::Unfinished, text)
        );
        assert!(sim.sent().is_empty() && sim.keys("files") == [1]);
    }
}

/// The commit does not arrive. The job tries the step once more, and then nothing is missing.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_was_not_done_after_all_is_not_named() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 1, Fault::HangBefore);
    let work = async |p: &Process, cx: &Cx<SimTx>| gives_a_file_up(p, cx, 2).await;
    start(&a, work).await.completed();
    let sent: Vec<_> = sim.sent().iter().map(|sent| sent.item).collect();
    assert_eq!((sim.keys("files"), sent), (vec![1], vec![1]));
}

/// The function has put its part somewhere else, where it lives for longer than the step.
#[tokio::test(start_paused = true)]
async fn r14_a_function_that_is_cut_off_is_named_although_its_part_lives_on() {
    let sim = Sim::new(1);
    let kept = RefCell::new(None);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, file: i64| {
            part.tx(async |tx| tx.insert("files", file, "").await)
                .await?;
            *kept.borrow_mut() = Some(part);
            pending().await
        };
        let _ = timeout(Duration::from_secs(5), files.each(1, each)).await;
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    let text = "step `files`, part 0 is done, but its function was cut off after that";
    assert_eq!(
        (error.kind(), whole(&error).as_str()),
        (ErrorKind::Unfinished, text)
    );
    // It does not take long to end either, although nobody has dropped the part.
    assert!(sim.elapsed() < Duration::from_secs(5) + AT_ONCE);
}

/// The same with a part that is not done. The step can be tried again at once, and the part that is still there
/// cannot be used any more.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_lives_on_is_given_back_with_its_step() {
    let sim = Sim::new(1);
    let kept = RefCell::new(None);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let insert = async |part: &Part<SimTx>, file: i64| {
            part.tx(async |tx| tx.insert("files", file, "").await).await
        };
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, _: i64| {
            *kept.borrow_mut() = Some(part);
            pending().await
        };
        let _ = timeout(Duration::from_secs(5), files.each(1, each)).await;
        let part = kept.take().expect("the function was not called");
        let refused = insert(&part, 2).await.expect_err("it can be used");
        assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");

        let files = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, file: i64| Ok(insert(&part, file).await?);
        files.each(1, each).await?;
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(
        error.kind(),
        ErrorKind::Misuse,
        "the job cannot hide it (R30)"
    );
    assert_eq!(sim.keys("files"), [1]);
    assert!(sim.elapsed() < Duration::from_secs(5) + AT_ONCE);
}

/// The function of a part returns before the work on it is over, or the job drops it. A task of its own goes on with
/// that work, or the job does so later. Nothing of it happens any more once the part is given back.
#[tokio::test(start_paused = true)]
async fn r11_what_was_left_behind_ends_when_its_part_is_given_back() {
    let hows = ["write", "send", "tx", "run", "a step inside of it"];
    let ways = ["a task", "a task of a dropped step", "later"];
    let cases = hows.iter().flat_map(|how| ways.map(|way| (*how, way)));
    // The work is in the function at some of these moments, and between two calls at others.
    for ((how, way), millis) in
        cases.flat_map(|case| (4000..6000).step_by(100).map(move |at| (case, at)))
    {
        let end = Duration::from_millis(millis);
        let sim = Sim::new(1);
        let last = Rc::new(Cell::new(Duration::ZERO));
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let left_behind = RefCell::new(None);
            let each = async |part: Part<SimTx>, _: i64| {
                let (sim, last) = (sim.clone(), Rc::clone(&last));
                let fails = async move || {
                    last.set(sim.elapsed());
                    sleep(Duration::from_millis(600)).await;
                    last.set(sim.elapsed());
                    Err::<(), _>(passing("busy"))
                };
                let mut own = Box::pin(async move {
                    let (items, inside) = (part.read(records(1..=1)), part.step("inside"));
                    match how {
                        "write" => drop(items.write(async |_, _| fails().await).await),
                        "send" => {
                            let send = async |_: &[i64], _| fails().await;
                            drop(items.send(Doubt::Resend, send).await);
                        }
                        "tx" => drop(part.tx(async |_| fails().await).await),
                        "run" => drop(part.run(async |_| fails().await).await),
                        _ => drop(inside.run(async |_| fails().await).await),
                    }
                });
                if way == "later" {
                    let _ = timeout(end, &mut own).await;
                    *left_behind.borrow_mut() = Some(own);
                } else {
                    spawn_local(own);
                    sleep(end).await;
                }
                match way {
                    "a task of a dropped step" => pending().await,
                    _ => Err("it takes too long".into()),
                }
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let _ = timeout(end + AT_ONCE, files.each(1, each)).await;
            sleep(LEASE * 2).await;
            if let Some(own) = left_behind.take() {
                own.await;
            }
            Ok(())
        };
        let a = sim.process("a");
        LocalSet::new().run_until(start(&a, work)).await.error();
        let last = last.get();
        let text = format!("{how}, {way}, {end:?}: {last:?}\n{}", sim.log());
        assert!(last > end / 2 && last < end + AT_ONCE * 2, "{text}");
    }
}

/// In memory a transaction begins without waiting for anything. The part is given back while the engine asks about the transaction of the
/// first call, and it gets no room for another one.
#[tokio::test(start_paused = true)]
async fn r11_nothing_comes_after_a_question_about_what_was_left_behind() {
    let (calls, given_back) = (Rc::new(Cell::new(0)), Rc::new(Notify::new()));
    let work = async |cx: Cx<MemoryTx>| {
        let each = async |part: Part<MemoryTx>, _: i64| {
            let (count, now) = (Rc::clone(&calls), Rc::clone(&given_back));
            spawn_local(async move {
                let items = part.step("items").read(records(1..=4)).max_rejects(4);
                let write = async |_: &mut MemoryTx, _: &[i64]| {
                    count.set(count.get() + 1);
                    if count.get() == 1 {
                        now.notified().await;
                    }
                    Err(bad("there is something wrong with one of them"))
                };
                items.write(write).await
            });
            sleep(Duration::from_secs(5)).await;
            assert_eq!(calls.get(), 1, "it waits");
            // The question takes as long as the one whether this part is still ours, after which it is given back.
            given_back.notify_one();
            Err("it takes too long".into())
        };
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let _ = files.each(1, each).await;
        sleep(LEASE).await;
        Ok(())
    };
    let store = Memory::new();
    let ended = Job::new("job", 1).run(&store, work);
    let ended = LocalSet::new().run_until(ended).await;
    assert_eq!(ended.unwrap_err().kind(), ErrorKind::Unfinished);
    assert_eq!(calls.get(), 1);
}

/// A save is on its way when a step is left behind, or a question whether a function has ended its transaction. That comes
/// to its end, but nothing comes after it, also if it could be done without waiting for anything.
#[tokio::test(start_paused = true)]
async fn r11_nothing_comes_after_the_last_save_of_what_was_left_behind() {
    let end = Duration::from_secs(5);
    let cases = [
        ("write", "commit", 1),
        ("write", "check", 1),
        ("send", "commit", 1),
        ("send", "commit", 2),
    ];
    for ((how, name, nth), seed) in cases
        .into_iter()
        .flat_map(|case| (0..100).map(move |seed| (case, seed)))
    {
        let sim = Sim::new(seed);
        let last = Rc::new(Cell::new(Duration::ZERO));
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let each = async |part: Part<SimTx>, _: i64| {
                let (sim, last) = (sim.clone(), Rc::clone(&last));
                spawn_local(async move {
                    let is_called = || last.set(sim.elapsed());
                    let items = part.step("items").read(records(1..=4)).chunks(2);
                    let items = items.max_rejects(1).map(async |n| {
                        is_called();
                        Ok(n)
                    });
                    let write = async |tx: &mut SimTx, _: &[i64]| {
                        is_called();
                        match name {
                            "check" => tx.fail(Cause::Data).await,
                            _ => Ok(()),
                        }
                    };
                    let send = async |_: &[i64], _| {
                        is_called();
                        Ok(())
                    };
                    match how {
                        "write" => items.write(write).await,
                        _ => items.send(Doubt::Resend, send).await,
                    }
                });
                sleep(end).await;
                Err("it takes too long".into())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let _ = files.each(1, each).await;
            sleep(LEASE).await;
            Ok(())
        };
        let a = sim.process("a").on(name, nth, Fault::Late(10));
        LocalSet::new().run_until(start(&a, work)).await.error();
        let last = last.get();
        let text = format!("{how}, {name} {nth}, seed {seed}: {last:?}\n{}", sim.log());
        assert!(last < end, "{text}");
    }
}

/// The job has put a step inside of its part aside, and comes to it once more. It does not wait for itself.
#[tokio::test(start_paused = true)]
async fn r11_a_step_that_was_left_behind_is_given_back_with_the_part_around_it() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let left_behind = RefCell::new(None);
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                let mut own = Box::pin(async move {
                    let step = part.step("a").parts(async || Ok(vec![1]));
                    let each = async |part: Part<SimTx>, _: i64| {
                        let work = async |_| {
                            sleep(Duration::from_secs(if is_first { 100 } else { 1 })).await;
                            Ok(())
                        };
                        Ok(part.step("b").run(work).await?)
                    };
                    step.each(1, each).await
                });
                if is_first {
                    let done = timeout(Duration::from_secs(5), &mut own).await;
                    *left_behind.borrow_mut() = Some(own);
                    done?
                } else {
                    own.await
                }?;
                Ok(())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            assert_eq!(files.each(1, each).await.is_err(), is_first);
        }
        let own = left_behind.take().expect("the function was not called");
        assert_eq!(own.await.unwrap_err().kind(), ErrorKind::Lost);
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
    assert!(
        sim.elapsed() < Duration::from_secs(6) + AT_ONCE,
        "{}",
        sim.log()
    );
}

/// A task of the job still works on a step, or on a part of one, when the job returns or is dropped. That ends with the
/// job, and somebody else can do the step at once.
#[tokio::test(start_paused = true)]
async fn r11_what_was_left_behind_ends_with_the_start() {
    let end = Duration::from_secs(5);
    for (is_dropped, is_part) in [(false, false), (false, true), (true, false), (true, true)] {
        let sim = Sim::new(1);
        let last = Rc::new(Cell::new(Duration::ZERO));
        let ticks = |last: &Rc<Cell<Duration>>| {
            let (sim, last) = (sim.clone(), Rc::clone(last));
            async move |_| loop {
                last.set(sim.elapsed());
                sleep(Duration::from_millis(600)).await;
            }
        };
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let (cx, ticks) = (cx.clone(), ticks(&last));
            spawn_local(async move {
                let step = cx.step("step");
                let done: Result<(), _> = match is_part {
                    true => {
                        let each = async |part: Part<SimTx>, _: i64| Ok(part.run(&ticks).await?);
                        step.parts(async || Ok(vec![1]))
                            .each(1, each)
                            .await
                            .map(drop)
                    }
                    false => step.run(&ticks).await,
                };
                assert_eq!(done.unwrap_err().kind(), ErrorKind::Lost);
            });
            sleep(end).await;
            match is_dropped {
                true => pending().await,
                false => Ok(()),
            }
        };
        let (a, b) = (sim.process("a"), sim.process("b"));
        let both = async {
            let _ = timeout(end + AT_ONCE, start(&a, work)).await;
            let since = sim.elapsed();
            let work = async |_: &Process, cx: &Cx<SimTx>| {
                let step = cx.step("step");
                match is_part {
                    true => {
                        let each = async |part: Part<SimTx>, _: i64| {
                            Ok(part.run(async |_| Ok(())).await?)
                        };
                        step.parts(async || Ok(vec![1])).each(1, each).await?;
                    }
                    false => step.run(async |_| Ok(())).await?,
                }
                Ok(())
            };
            start(&b, work).await.completed();
            assert!(sim.elapsed() < since + AT_ONCE, "{}", sim.log());
            sleep(LEASE * 2).await;
        };
        LocalSet::new().run_until(both).await;
        let last = last.get();
        let text = format!("{is_dropped}, {is_part}: {last:?}\n{}", sim.log());
        assert!(last > end / 2 && last < end + AT_ONCE * 2, "{text}");
    }
}

/// What a step waits for before it has a part comes when nobody waits for the step any more: the part around it was given
/// back, or the job has returned. This is the answer to one of its calls, or the function that splits it.
#[tokio::test(start_paused = true)]
async fn r11_a_step_that_was_left_behind_is_not_begun() {
    // What comes late, and how many functions of the step were called before that.
    let cases = [
        (true, "unfinished", 1, 0),
        (true, "take", 2, 0),
        (false, "unfinished", 1, 0),
        (false, "function", 1, 0),
        (false, "split", 1, 1),
        (false, "take", 2, 1),
        (false, "take", 3, 2),
    ];
    let (end, late_by) = (Duration::from_secs(5), 10);
    for (is_whole, late, nth, before) in cases {
        for is_inside in [false, true] {
            let sim = Sim::new(1);
            // The step around it makes the same calls first.
            let around = match late {
                _ if !is_inside => 0,
                "take" => 2,
                _ => 1,
            };
            let mut a = sim.process("a");
            if late != "function" {
                a = a.on(late, nth + around, Fault::Late(late_by));
            }
            let (calls, left) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(None)));
            let work = async |_: &Process, cx: &Cx<SimTx>| {
                let leave = async |step: Step<SimTx>| {
                    let (sim, calls, left) = (sim.clone(), Rc::clone(&calls), Rc::clone(&left));
                    spawn_local(async move {
                        let work = async |_| {
                            calls.set(calls.get() + 1);
                            Ok(())
                        };
                        let split = async || {
                            if late == "function" {
                                sleep(Duration::from_secs(late_by)).await;
                            }
                            calls.set(calls.get() + 1);
                            Ok(vec![1, 2])
                        };
                        let each = async |part: Part<SimTx>, _: i64| Ok(part.run(work).await?);
                        let done = match is_whole {
                            true => step.run(work).await,
                            false => step.parts(split).each(1, each).await.map(drop),
                        };
                        left.set(Some((done.unwrap_err().kind(), sim.elapsed())));
                    });
                    sleep(end).await;
                };
                if is_inside {
                    let each = async |part: Part<SimTx>, _: i64| {
                        leave(part.step("step")).await;
                        Err("it takes too long".into())
                    };
                    let files = cx.step("files").parts(async || Ok(vec![1]));
                    files.each(1, each).await.unwrap_err();
                    sleep(Duration::from_secs(late_by)).await;
                } else {
                    leave(cx.step("step")).await;
                }
                Ok(())
            };
            let both = async {
                start(&a, work).await.error();
                sleep(Duration::from_secs(late_by)).await;
            };
            LocalSet::new().run_until(both).await;
            let text = format!("{is_whole}, {late} {nth}, {is_inside}\n{}", sim.log());
            assert_eq!(calls.get(), before, "{text}");
            assert!(sim.leases().iter().all(|lease| lease.owner == 0), "{text}");
            let (kind, at) = left.get().expect("it has ended");
            assert!(
                kind == ErrorKind::Lost && at < end + AT_ONCE,
                "{at:?}, {text}"
            );
        }
    }
}

/// The job has put its work on a part aside and comes back to it when the part was given back. Tokio can let others go
/// first at any moment of that. The work does not go on for that reason.
#[tokio::test(start_paused = true)]
async fn r11_what_was_put_aside_does_not_go_on_at_any_moment() {
    type Aside<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + 'a>>;

    let budget = budget::all().await;
    for (is_split, left) in [false, true]
        .iter()
        .flat_map(|is| (1..12).map(move |n| (*is, n)))
    {
        let sim = Sim::new(1);
        let polls = Cell::new(0);
        let never = &async || {
            poll_fn(|_| {
                polls.set(polls.get() + 1);
                Poll::<Result<_>>::Pending
            })
            .await
        };
        let aside = RefCell::new(None::<Aside<'_>>);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let each = async |part: Part<SimTx>, _: i64| {
                let mut own: Aside<'_> = match is_split {
                    false => Box::pin(async move { part.run(async |_| never().await).await }),
                    true => Box::pin(async move {
                        let split = async || {
                            never().await?;
                            Ok(vec![1])
                        };
                        let parts = part.step("inner").parts(split);
                        parts.each(1, async |_, _: i64| Ok(())).await.map(|_| ())
                    }),
                };
                let answer = timeout(AT_ONCE, &mut own).await;
                assert!(answer.is_err(), "{answer:?}");
                aside.replace(Some(own));
                Err("that is enough".into())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            files.each(1, each).await.unwrap_err();
            let mut late = aside.take().expect("it was put aside");
            let before = polls.get();
            assert!(before > 0);
            yield_now().await;
            let mut is_first = true;
            let late = poll_fn(|cx| {
                if std::mem::take(&mut is_first) {
                    (left..budget).for_each(|_| budget::use_up(cx));
                }
                late.as_mut().poll(cx)
            });
            let error = late.await.unwrap_err();
            assert_eq!(polls.get(), before, "split: {is_split}, {left} left");
            assert_eq!(error.kind(), ErrorKind::Lost, "{error:?}");
            Ok(())
        };
        start(&sim.process("a"), work).await.error();
    }
}

/// The work of the part is done. What its function does after that is not cut off, because nobody else would do it.
#[tokio::test(start_paused = true)]
async fn r11_a_function_that_has_done_its_work_goes_on() {
    for is_inside in [false, true] {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let rest = Rc::new(Cell::new(0));
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let leave = async |step: Step<SimTx>| {
                let rest = Rc::clone(&rest);
                spawn_local(async move {
                    let each = async |part: Part<SimTx>, _: i64| {
                        part.run(async |_| Ok(())).await?;
                        sleep(Duration::from_secs(10)).await;
                        rest.set(rest.get() + 1);
                        Ok(())
                    };
                    step.parts(async || Ok(vec![1])).each(1, each).await
                });
                sleep(Duration::from_secs(5)).await;
            };
            if is_inside {
                let each = async |part: Part<SimTx>, _: i64| {
                    leave(part.step("step")).await;
                    Ok(())
                };
                let files = cx.step("files").parts(async || Ok(vec![1]));
                files.each(1, each).await?;
            } else {
                leave(cx.step("step")).await;
            }
            Ok(())
        };
        let both = async {
            start(&a, work).await.completed();
            assert!(sim.elapsed() < Duration::from_secs(5) + AT_ONCE && rest.get() == 0);
            sleep(Duration::from_secs(10)).await;
        };
        LocalSet::new().run_until(both).await;
        assert_eq!(rest.get(), 1, "{is_inside}\n{}", sim.log());
    }
}

/// The second file is always broken.
#[test]
fn r14_every_other_part_is_done_once_whatever_happens() {
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
            let each = async |part: Part<SimTx>, file: i64| {
                let work = async |tx: &mut SimTx| {
                    p.point("writing").await?;
                    if file == 2 {
                        return Err("it is broken".into());
                    }
                    tx.upsert("files", file, "").await
                };
                Ok(part.tx(work).await?)
            };
            files.each(2, each).await?;
            Ok(())
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let mut rows = sim.rows("files");
        rows.sort_by_key(|row| row.key);
        let rows: Vec<_> = rows.iter().map(|row| (row.key, row.writes)).collect();
        assert_eq!(rows, [(1, 1), (3, 1)]);
    });
    explorer.fails().pairs(500).run();
}

// ----- R15 -----

/// What it is unless set.
const HOUR: Duration = Duration::from_secs(60 * 60);

/// Starts a job with a step that never ends. Returns the error, and how long it took. The part has
/// to be given back, or the next start would wait for its lease.
async fn never_ends(work: impl AsyncFn(&Process, &Cx<SimTx>) -> Result<()>) -> (Error, Duration) {
    let sim = Sim::new(1);
    let error = start(&sim.process("a"), work).await.error();
    assert!(sim.leases().iter().all(|lease| lease.owner == 0));
    (error, sim.elapsed())
}

/// In real time. The function does not let go of its thread, so it cannot be cut off. But after the
/// stall limit its lease is not renewed any more.
#[test]
fn r15_a_function_that_keeps_its_thread_does_not_keep_its_part() {
    let sim = Sim::new(1);
    let run = |name: &str, blocked: Duration| {
        let process = sim.process(name);
        std::thread::spawn(move || {
            let mut runtime = tokio::runtime::Builder::new_multi_thread();
            let runtime = runtime.worker_threads(2).enable_time().build().unwrap();
            let job = Job::new("job", "1").lease(Duration::from_secs(1));
            let job = job.stall_limit(Duration::from_secs(2));
            let work = async |cx: Cx<SimTx>| {
                let work = async |_| {
                    std::thread::sleep(blocked);
                    Ok(())
                };
                Ok(cx.step("step").run(work).await?)
            };
            let since = Instant::now();
            let ended = runtime.block_on(job.run(&process, work));
            (ended.map(|_| ()), since.elapsed())
        })
    };
    let a = run("a", Duration::from_secs(8));
    std::thread::sleep(Duration::from_millis(500));
    let (ended, took) = run("b", Duration::ZERO).join().unwrap();
    ended.unwrap();
    assert!(took < Duration::from_secs(6), "it took {took:?}");
    // Its own error comes too late, and `b` has done the step.
    let (ended, _) = a.join().unwrap();
    ended.unwrap();
}

/// Never returns, but its transaction stays.
async fn forever(tx: &mut SimTx) -> Result<()> {
    loop {
        sleep(LEASE / 2).await;
        tx.get("rows", 1).await?;
    }
}

/// A function that never returns, of every kind there is.
#[tokio::test(start_paused = true)]
async fn r15_a_function_that_never_returns_ends_after_an_hour() {
    async fn ends(work: impl AsyncFn(&Process, &Cx<SimTx>) -> Result<()>) {
        let (error, took) = never_ends(work).await;
        assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
        assert!(error.to_string().contains("`step`"), "{error}");
        assert!(took >= HOUR && took < HOUR + 2 * LEASE, "{took:?}");
    }
    ends(async |_, cx| Ok(cx.step("step").run(async |_| pending().await).await?)).await;
    ends(async |_, cx| Ok(cx.step("step").tx(forever).await?)).await;
    ends(async |p, cx| {
        let numbers = cx.step("step").read(p.numbers(1..=3));
        numbers.write(async |tx, _| forever(tx).await).await?;
        Ok(())
    })
    .await;
    ends(async |p, cx| {
        let numbers = cx.step("step").read(p.numbers(1..=3));
        let numbers = numbers.map(async |_| pending::<Result<i64>>().await);
        numbers.write(async |_, _| Ok(())).await?;
        Ok(())
    })
    .await;
    ends(async |p, cx| {
        let numbers = cx.step("step").read(p.numbers(1..=3));
        numbers
            .send(Doubt::Resend, async |_, _| pending().await)
            .await?;
        Ok(())
    })
    .await;
    ends(async |_, cx| {
        let page = |_: Option<i64>| pending::<Result<Vec<i64>>>();
        let numbers = cx.step("step").read(pages("n", page, |n| *n));
        numbers.write(async |_, _| Ok(())).await?;
        Ok(())
    })
    .await;
    ends(async |_, cx| {
        let parts = cx.step("step").parts(async || Ok(vec![()]));
        parts.each(1, async |_, _| pending().await).await?;
        Ok(())
    })
    .await;
    ends(async |_, cx| {
        let parts = cx.step("step").parts(async || Ok(vec![()]));
        let each = async |part: Part<SimTx>, ()| {
            let inner = part.step("inner");
            Ok(inner.run(async |_| pending().await).await?)
        };
        parts.each(1, each).await?;
        Ok(())
    })
    .await;
}

/// The database ends a transaction of which it hears nothing for longer than a lease. What the function does after
/// that would be for nothing, so it is cut off, and there is no need to wait for an hour.
#[tokio::test(start_paused = true)]
async fn r15_a_function_that_leaves_its_transaction_alone_ends_sooner() {
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        Ok(cx
            .step("step")
            .tx(async |_| pending::<Result<()>>().await)
            .await?)
    };
    let (error, took) = never_ends(work).await;
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error}");
    assert!(error.to_string().contains("`step`"), "{error}");
    let patience = Duration::from_secs(120);
    assert!(took >= patience && took < patience + 2 * LEASE, "{took:?}");
}

/// Works with its transaction until the server vanishes. The answer never comes.
async fn vanish(sim: &Sim, tx: &mut SimTx) -> Result<()> {
    tx.upsert("rows", 9, "").await?;
    sim.failover(0);
    pending().await
}

/// The items 1 to 3, of which 2 is bad. In one of the calls of its function the server may vanish. Returns how often
/// a transaction was undone, and how long it all took.
async fn with_a_server_that_vanishes(kind: &str, call: Option<usize>) -> (usize, Duration) {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let write = async |tx: &mut SimTx, items: &[i64]| {
        calls.set(calls.get() + 1);
        if call == Some(calls.get()) {
            vanish(&sim, tx).await?;
        }
        if kind == "bad item" && items.contains(&2) {
            tx.fail(Cause::Data).await?;
        }
        for n in items {
            tx.insert("rows", *n, "").await?;
        }
        Ok(())
    };
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let step = cx.step("step");
        let numbers = p.numbers(1..=3);
        match kind {
            "tx" => step.tx(async |tx| write(tx, &[1, 3]).await).await?,
            "write" => {
                step.read(numbers).write(write).await?;
            }
            "bad item" => {
                step.read(numbers).max_rejects(1).write(write).await?;
            }
            _ => {
                let send = async |_: &[i64], _| Ok(());
                let then =
                    async |tx: &mut SimTx, items: &[i64], _: Option<&()>| write(tx, items).await;
                step.read(numbers)
                    .send_then(Doubt::Resend, send, then)
                    .await?;
            }
        }
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
    let there = sim.keys("rows");
    let expected: &[i64] = if ["tx", "bad item"].contains(&kind) {
        &[1, 3]
    } else {
        &[1, 2, 3]
    };
    assert_eq!(there, expected, "{kind}\n{}", sim.log());
    (sim.log().matches("rollback").count(), sim.elapsed())
}

/// The server vanishes while a function waits for an answer. As soon as the new one says that it does not have the
/// transaction, the function is cut off and called again. Nobody waits until the old transaction is undone.
#[tokio::test(start_paused = true)]
async fn r15_a_function_whose_transaction_is_gone_is_called_again() {
    let has_savepoints = Sim::new(1).has_savepoints();
    // The second call of the function with the bad item is one that looks for it.
    for (kind, call) in [
        ("tx", 1),
        ("write", 1),
        ("then", 1),
        ("bad item", 1),
        ("bad item", 2),
    ] {
        let (undone, _) = with_a_server_that_vanishes(kind, None).await;
        let (undone_then, took) = with_a_server_that_vanishes(kind, Some(call)).await;
        // This call is the first one with a savepoint. So nothing has shown yet that savepoints do no harm, and the bad item has to be refused
        // once more without one (R21).
        let more = usize::from(has_savepoints && (kind, call) == ("bad item", 2));
        assert_eq!(undone + more, undone_then, "{kind}, call {call}");
        assert!(took >= LEASE / 3, "{kind}, call {call}: {took:?}");
        assert!(took < LEASE / 3 + AT_ONCE, "{kind}, call {call}: {took:?}");
    }
}

/// However long it takes.
#[tokio::test(start_paused = true)]
async fn r15_a_function_goes_on_for_as_long_as_its_transaction_is_there() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let work = async |tx: &mut SimTx| {
            calls.set(calls.get() + 1);
            for n in 1..=10 {
                takes(LEASE - AT_ONCE).await?;
                tx.upsert("rows", n, "").await?;
            }
            Ok(())
        };
        Ok(cx.step("step").tx(work).await?)
    };
    start(&sim.process("a"), work).await.completed();
    assert_eq!(calls.get(), 1);
    assert_eq!(sim.keys("rows").len(), 10);
}

/// There is no part yet, but this waits for ever, too.
#[tokio::test(start_paused = true)]
async fn r15_a_split_that_never_returns_ends_after_an_hour() {
    let split = async || pending::<Result<Vec<i64>>>().await;
    let work = async |p: &Process, cx: &Cx<SimTx>| files(p, cx, split).await;
    let (error, _) = never_ends(work).await;
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
}

#[tokio::test(start_paused = true)]
async fn r15_the_stall_limit_can_be_set() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(5));
        let work = async |cx: Cx<SimTx>| {
            Ok(cx
                .step("step")
                .run(async |_| pending::<Result<()>>().await)
                .await?)
        };
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
    let took = sim.elapsed();
    assert!(took >= Duration::from_secs(5) && took < Duration::from_secs(5) + AT_ONCE);
}

/// Before `b` works on a step for which `a` has saved nothing, it looks for steps inside of it. This call
/// never gets an answer.
#[tokio::test(start_paused = true)]
async fn r15_the_stall_limit_counts_from_the_beginning_of_the_part() {
    for kind in ["run", "tx", "write", "send"] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let job = Job::new("job", "1").stall_limit(Duration::from_secs(5));
            let work = async |cx: Cx<SimTx>| {
                let step = cx.step("step");
                let numbers = p.numbers(1..=3);
                match kind {
                    "run" => step.run(async |_| p.point("work").await).await?,
                    "tx" => step.tx(async |_| p.point("work").await).await?,
                    "write" => {
                        let write = async |_: &mut SimTx, _: &[i64]| p.point("work").await;
                        step.read(numbers).write(write).await?;
                    }
                    _ => {
                        let send = async |_: &[i64], _| p.point("work").await;
                        step.read(numbers).send(Doubt::Resend, send).await?;
                    }
                }
                Ok(())
            };
            p.job(job, work).await
        };
        let a = sim.process("a").on("begin", 1, Fault::DieBefore);
        assert!(a.start(program).await.died());
        let b = sim.process("b").on("begun", 1, Fault::HangBefore);
        let error = b.start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Stalled, "{kind}: {error}");
        let took = sim.elapsed();
        assert!(
            took < LEASE + Duration::from_secs(5) + AT_ONCE,
            "{kind}: {took:?}"
        );
    }
}

/// Four chunks that take 40 minutes each, which is much longer than an hour together.
async fn slow(p: &Process, cx: &Cx<SimTx>) -> Result<()> {
    let numbers = cx.step("load").read(p.numbers(1..=4)).chunks(1);
    let numbers = numbers.map(async |n| {
        sleep(Duration::from_secs(40 * 60)).await;
        Ok(n)
    });
    let write = async |tx: &mut SimTx, items: &[i64]| tx.upsert("rows", items[0], "").await;
    numbers.write(write).await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn r15_the_time_begins_again_with_every_chunk() {
    let sim = Sim::new(1);
    start(&sim.process("a"), slow).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4]);
}

/// The limit is for the owner of a part, not for a process that waits for it.
#[tokio::test(start_paused = true)]
async fn r15_a_process_that_waits_for_another_one_has_no_stall_limit() {
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let (a, b) = tokio::join!(start(&a, slow), start(&b, slow));
    a.completed();
    b.completed();
    assert!(sim.elapsed() > 2 * HOUR);
}

/// A file with a sheet that has four steps of 40 minutes. They keep the sheet and the file alive.
#[tokio::test(start_paused = true)]
async fn r15_what_a_step_saves_counts_for_every_part_it_is_in() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![()]));
        let each = async |file: Part<SimTx>, ()| {
            let sheets = file.step("sheets").parts(async || Ok(vec![()]));
            let each = async |sheet: Part<SimTx>, ()| {
                for n in 1..=4 {
                    let step = sheet.step(format!("step {n}"));
                    let work = async |_| takes(Duration::from_secs(40 * 60)).await;
                    step.run(work).await?;
                }
                Ok(())
            };
            sheets.each(1, each).await?;
            Ok(())
        };
        files.each(1, each).await?;
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
}

/// `b` waits for the part. If `a` waited for the answer, its lease would run out.
#[tokio::test(start_paused = true)]
async fn r15_a_heartbeat_that_is_never_answered_does_not_cost_the_lease() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let work = async |_| {
            calls.set(calls.get() + 1);
            takes(Duration::from_secs(100)).await
        };
        Ok(cx.step("step").run(work).await?)
    };
    // The first one comes before the job.
    let a = sim.process("a").on("beat", 2, Fault::HangBefore);
    let b = sim.process("b");
    let later = async {
        sleep(Duration::from_secs(1)).await;
        start(&b, work).await
    };
    let (a, b) = tokio::join!(start(&a, work), later);
    a.completed();
    b.completed();
    assert_eq!(calls.get(), 1);
}

/// A call that is never answered is given up after a lease, and made again.
#[tokio::test(start_paused = true)]
async fn r15_a_call_to_the_database_has_the_time_limit_of_a_lease() {
    for (lease, secs) in [(None, 30), (Some(5), 5)] {
        for point in ["open", "take", "split", "begin", "commit", "finish"] {
            let sim = Sim::new(1);
            let program = async |p: Process| {
                let mut job = Job::new("job", "1");
                if let Some(secs) = lease {
                    job = job.lease(Duration::from_secs(secs));
                }
                let work = async |cx| files(&p, &cx, async || Ok(vec![1])).await;
                p.job(job, work).await
            };
            let a = sim.process("a").on(point, 1, Fault::HangBefore);
            a.start(program).await.completed();
            assert_eq!(sim.rows("files")[0].writes, 1);
            let took = sim.elapsed();
            assert!(took >= Duration::from_secs(secs), "{point}: {took:?}");
            assert!(
                took < Duration::from_secs(secs) + AT_ONCE,
                "{point}: {took:?}"
            );
        }
    }
}

/// Takes the part away from its owner and gives it back at once. Whatever does this, the owner cannot
/// save anything.
async fn take_away(sim: &Sim) -> Result<()> {
    for lease in sim.leases() {
        let at = StepId {
            run: lease.run,
            step: lease.step.into(),
        };
        sim.release(lease.owner).await?;
        sim.take(&at, lease.start, 1, LEASE, &[], &[]).await?;
        sim.release(1).await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn r15_a_part_that_is_lost_five_times_in_a_row_ends_its_step() {
    for is_split in [true, false] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let work = async |_: &mut SimTx| {
                calls.set(calls.get() + 1);
                take_away(&sim).await
            };
            if !is_split {
                return Ok(cx.step("files").tx(work).await?);
            }
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, _: i64| Ok(part.tx(&work).await?);
            files.each(1, each).await?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(error.kind(), ErrorKind::Database, "{error}");
        assert!(error.to_string().contains("5 times in a row"), "{error}");
        assert_eq!(calls.get(), 5);
    }
}

#[tokio::test(start_paused = true)]
async fn r15_a_part_that_is_lost_more_often_goes_on_if_something_is_saved_in_between() {
    let sim = Sim::new(1);
    let seen = RefCell::new(BTreeSet::new());
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let write = async |tx: &mut SimTx, items: &[i64]| {
            let is_new = seen.borrow_mut().insert(items[0]);
            if is_new {
                take_away(&sim).await?;
            }
            tx.insert("rows", items[0], "").await
        };
        let items = cx.step("load").read(records(1..=12)).chunks(1);
        items.write(write).await?;
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
    assert_eq!(sim.keys("rows"), (1..=12).collect::<Vec<_>>());
}

/// From some call on the database never answers again. All that the engine still wants from it shares
/// two minutes, and a call that was made in this time can take as long as a lease.
#[tokio::test(start_paused = true)]
async fn r15_a_start_ends_although_the_database_never_answers_again() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, file: i64| {
            Ok(part
                .tx(async |tx| tx.upsert("files", file, "").await)
                .await?)
        };
        files.each(1, each).await?;
        Ok(())
    };
    let a = sim.process("a");
    start(&a, work).await.completed();
    for first in 1..=a.points().len() {
        let sim = Sim::new(1);
        let hangs = |a: Process, number| a.at(number, Fault::HangBefore);
        let a = (first..first + 200).fold(sim.process("a"), hangs);
        // Not all of these are ever reached, which `Process::start` would not accept.
        let error = job(a, work).await.unwrap_err();
        assert_eq!(
            error.kind(),
            ErrorKind::Unavailable,
            "from {first} on: {error}"
        );
        let took = sim.elapsed();
        assert!(took < LEASE * 10, "from {first} on: {took:?}");
    }
}

/// Works in a transaction for so many seconds. The database would end one of which it hears nothing.
async fn works_for(tx: &mut SimTx, secs: u64) -> Result<()> {
    for _ in 0..secs / 10 {
        sleep(Duration::from_secs(10)).await;
        tx.get("rows", 0).await?;
    }
    Ok(())
}

/// The database has room for the transactions of two functions, and each of the six takes 100 seconds. The last ones wait for
/// longer than a start tries again, and with their work this is longer than a part may go without saving anything.
#[tokio::test(start_paused = true)]
async fn r15_a_part_that_waits_for_room_does_not_fail() {
    for writes in [false, true] {
        let sim = Sim::new(1);
        sim.set_rooms(2);
        let program = async |p: Process| {
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    works_for(tx, 100).await?;
                    tx.insert("rows", n, "").await
                };
                if writes {
                    let write = part.read(records([n]));
                    write.write(async |tx, _| work(tx).await).await?;
                } else {
                    part.tx(work).await?;
                }
                Ok(())
            };
            let work = async |cx: Cx<SimTx>| {
                let long = cx.step("long").parts(async || Ok(vec![1, 2, 3, 4, 5, 6]));
                long.each(6, each).await?;
                Ok(())
            };
            let job = Job::new("job", "1").stall_limit(Duration::from_secs(150));
            p.job(job, work).await
        };
        sim.process("a").start(program).await.completed();
        assert_eq!(sim.keys("rows").len(), 6, "writes: {writes}");
        let took = sim.elapsed().as_secs();
        assert!((300..310).contains(&took), "writes: {writes}, {took}");
    }
}

/// The second part has used 80 of its 95 seconds when it begins to wait. The first one works until 90, and the third one until 180.
#[tokio::test(start_paused = true)]
async fn r15_a_part_that_waits_for_room_keeps_the_time_it_has_left() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let program = async |p: Process| {
        let each = async |part: Part<SimTx>, n: i64| {
            let slow = async |n: i64| {
                sleep(Duration::from_secs(if n == 2 { 80 } else { 0 })).await;
                Ok(n)
            };
            let write = async |tx: &mut SimTx, items: &[i64]| {
                works_for(tx, if items == [2] { 10 } else { 90 }).await?;
                tx.insert("rows", items[0], "").await
            };
            part.read(records([n])).map(slow).write(write).await?;
            Ok(())
        };
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("step").parts(async || Ok(vec![1, 2, 3]));
            Ok(parts.each(3, each).await?)
        };
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(95));
        p.job(job, work).await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(sim.keys("rows").last(), Some(&2));
    assert_eq!(sim.elapsed().as_secs(), 190);
}

/// Something is saved shortly after the part has begun. So only a moment is left when the time is looked at again.
#[tokio::test(start_paused = true)]
async fn r15_the_stall_limit_is_kept_to_the_moment() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let slow = async |n: i64| {
            sleep(Duration::from_millis(if n == 1 { 200 } else { 100_400 })).await;
            Ok(n)
        };
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("step").read(records(1..=2)).chunks(1).map(slow);
            items
                .write(async |tx, items| tx.insert("rows", items[0], "").await)
                .await?;
            Ok(())
        };
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(100));
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
    assert_eq!(sim.keys("rows"), [1]);
    let took = sim.elapsed();
    assert!(took < Duration::from_millis(100_400), "{took:?}");
}

/// The second part has used 80 of its 95 seconds when it begins to wait for the two others, until 180. After that it works for 20.
#[tokio::test(start_paused = true)]
async fn r15_a_part_has_no_more_time_because_it_has_waited_for_room() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let program = async |p: Process| {
        let each = async |part: Part<SimTx>, n: i64| {
            let slow = async |n: i64| {
                sleep(Duration::from_secs(if n == 2 { 80 } else { 0 })).await;
                Ok(n)
            };
            let write = async |tx: &mut SimTx, items: &[i64]| {
                works_for(tx, if items == [2] { 20 } else { 90 }).await
            };
            part.read(records([n])).map(slow).write(write).await?;
            Ok(())
        };
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("step").parts(async || Ok(vec![1, 2, 3]));
            Ok(parts.each(3, each).await?)
        };
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(95));
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
    assert_eq!(sim.elapsed().as_secs(), 180 + 15);
}

/// Each of the three needs 100 of 150 seconds, and the last one waits for 200.
#[tokio::test(start_paused = true)]
async fn r15_that_a_step_waits_for_room_does_not_count_for_the_part_around_it() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let program = async |p: Process| {
        let each = async |part: Part<SimTx>, n: i64| {
            let work = async |tx: &mut SimTx| {
                works_for(tx, 100).await?;
                tx.insert("rows", n, "").await
            };
            Ok(part.step("inner").tx(work).await?)
        };
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("step").parts(async || Ok(vec![1, 2, 3]));
            Ok(parts.each(3, each).await?)
        };
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(150));
        p.job(job, work).await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(sim.keys("rows").len(), 3);
    assert_eq!(sim.elapsed().as_secs(), 300);
}

/// A function has all the room there is, or waits for it, when the job puts it aside and never comes back to it. It has it for as long
/// as it may go without saving anything.
#[tokio::test(start_paused = true)]
async fn r15_a_function_that_was_put_aside_does_not_keep_its_room_for_ever() {
    for has_to_wait in [false, true] {
        let sim = Sim::new(1);
        sim.set_rooms(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let insert = async |tx: &mut SimTx| tx.insert("rows", 1, "").await;
            let first = async {
                match has_to_wait {
                    true => {
                        cx.step("first")
                            .tx(async |tx| works_for(tx, 60).await)
                            .await
                    }
                    false => Ok(()),
                }
            };
            let aside = cx.step("aside").tx(async |tx| works_for(tx, 9000).await);
            let rest = async {
                sleep(Duration::from_secs(5)).await;
                let mut aside = Box::pin(aside);
                assert!(timeout(AT_ONCE, &mut aside).await.is_err());
                let last = cx.step("last").tx(insert);
                timeout(2 * HOUR, last).await.expect("it waits for ever")?;
                Ok::<_, Error>(aside)
            };
            let ((), aside) = tokio::try_join!(first, rest)?;
            assert_eq!(aside.await.unwrap_err().kind(), ErrorKind::Stalled);
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
        assert_eq!(sim.keys("rows"), [1]);
        let took = sim.elapsed();
        assert!(took > HOUR && took < HOUR + 3 * LEASE, "{took:?}");
    }
}

/// On several threads a part can be given back while a function in it works. Here the function itself lets the one of the part
/// around it go on, which has failed, and in one of the rounds the part is given back at that moment. The function has not
/// heard of it when it asks for room, and the job does not come back to it.
#[tokio::test(start_paused = true)]
async fn r15_a_part_that_was_given_back_gets_no_room_any_more() {
    let mut in_between = [false; 2];
    let rounds = (0..12).flat_map(|polls| [(polls, false), (polls, true)]);
    for (polls, has_to_wait) in rounds {
        let sim = Sim::new(1);
        sim.set_rooms(1);
        let went_on = Cell::new(false);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let (handed_out, fails) = (RefCell::new(None), Notify::new());
            let each = async |part: Part<SimTx>, _: i64| {
                *handed_out.borrow_mut() = Some(part.step("inner"));
                fails.notified().await;
                Err("it gives up".into())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let files = RefCell::new(Box::pin(files.each(1, each).fuse()));
            let go_on = || drop(files.borrow_mut().as_mut().now_or_never());
            let tick = Duration::from_millis(1);
            while handed_out.borrow().is_none() {
                go_on();
                sleep(tick).await;
            }

            let (is_at_work, goes_on) = (Cell::new(false), Notify::new());
            let turn = async |n: i64| {
                is_at_work.set(true);
                goes_on.notified().await;
                went_on.set(true);
                go_on();
                Ok(n)
            };
            let insert = async |tx: &mut SimTx, n: i64| tx.insert("rows", n, "").await;
            let step = handed_out.take().expect("there is one");
            let step = step.read(records([1])).map(turn);
            let mut aside = Box::pin(step.write(async |tx, _| insert(tx, 1).await).fuse());
            while !is_at_work.get() {
                let _ = aside.as_mut().now_or_never();
                sleep(tick).await;
            }
            let has_room = Notify::new();
            let first = cx.step("first").tx(async |tx| {
                has_room.notify_one();
                works_for(tx, if has_to_wait { 10 } else { 0 }).await
            });
            let last = async {
                if has_to_wait {
                    has_room.notified().await;
                }
                fails.notify_one();
                for _ in 0..polls {
                    go_on();
                    sleep(tick).await;
                }
                goes_on.notify_one();
                let _ = aside.as_mut().now_or_never();
                cx.step("last").tx(async |tx| insert(tx, 2).await).await
            };
            let both = async {
                match has_to_wait {
                    true => tokio::try_join!(first, last).map(drop),
                    false => last.await,
                }
            };
            timeout(2 * HOUR, both).await.expect("it waits for ever")?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
        assert_eq!(sim.keys("rows"), [2]);
        in_between[usize::from(has_to_wait)] |= went_on.get() && sim.elapsed() < 2 * LEASE;
    }
    assert_eq!(
        in_between, [true; 2],
        "it was not given back at that moment"
    );
}

/// The job puts a function aside that has the only room, and comes back to it when its hour is over. Another one has the room then.
#[tokio::test(start_paused = true)]
async fn r15_a_function_that_has_lost_its_room_does_not_go_on() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let went_on = Cell::new(false);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let go_on = Notify::new();
        let slow = async |_: &mut SimTx| {
            go_on.notified().await;
            went_on.set(true);
            Ok(())
        };
        let mut aside = Box::pin(cx.step("aside").tx(slow));
        assert!(timeout(AT_ONCE, &mut aside).await.is_err());
        let is_at_work = Cell::new(false);
        let next = async |tx: &mut SimTx| {
            is_at_work.set(true);
            works_for(tx, 300).await?;
            is_at_work.set(false);
            Ok(())
        };
        let come_back = async {
            sleep(HOUR + LEASE).await;
            assert!(is_at_work.get(), "nobody else has the room");
            go_on.notify_one();
            aside.await
        };
        let (next, aside) = tokio::join!(cx.step("next").tx(next), come_back);
        next?;
        assert_eq!(aside.unwrap_err().kind(), ErrorKind::Stalled);
        Ok(())
    };
    start(&sim.process("a"), work).await.error();
    assert!(!went_on.get(), "two functions were at work");
}

/// The job comes back to a function when its time is up, and before anybody else has looked at that.
#[tokio::test(start_paused = true)]
async fn r15_a_function_whose_time_is_up_does_not_go_on() {
    for splits in [false, true] {
        let sim = Sim::new(1);
        let went_on = Cell::new(false);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let slow = async || {
                sleep(Duration::from_secs(3)).await;
                went_on.set(true);
                Ok(())
            };
            let split = async || slow().await.map(|()| vec![1]);
            let each = async |part: Part<SimTx>, _: i64| Ok(part.run(async |_| Ok(())).await?);
            let mut aside = Box::pin(async {
                match splits {
                    true => {
                        let parts = cx.step("aside").parts(split);
                        parts.each(1, each).await.map(drop)
                    }
                    false => cx.step("aside").tx(async |_| slow().await).await,
                }
            });
            assert!(timeout(AT_ONCE, &mut aside).await.is_err());
            sleep(Duration::from_secs(5)).await;
            assert_eq!(aside.await.unwrap_err().kind(), ErrorKind::Stalled);
            Ok(())
        };
        let work = async |p: Process| {
            let job = Job::new("job", "1").stall_limit(Duration::from_secs(5));
            p.job(job, async |cx| work(&p, &cx).await).await
        };
        sim.process("a").start(work).await.error();
        assert!(!went_on.get(), "splits: {splits}");
    }
}

/// The same if something has kept the thread until then, so that no timer had its turn.
#[tokio::test]
async fn r15_a_function_whose_time_is_up_does_not_go_on_before_a_late_timer() {
    let sim = Sim::new(1);
    let (at_work, went_on) = (Cell::new(0), Cell::new(0));
    let (short, limit) = (Duration::from_millis(200), Duration::from_secs(2));
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let slow = async || {
            at_work.set(at_work.get() + 1);
            sleep(short).await;
            went_on.set(went_on.get() + 1);
        };
        let split = async || {
            slow().await;
            Ok(vec![1])
        };
        let each = async |_: Part<SimTx>, _: i64| Ok(());
        let mut parts = Box::pin(cx.step("parts").parts(split).each(1, each));
        let mut step = Box::pin(cx.step("step").tx(async |_| {
            slow().await;
            Ok(())
        }));
        while at_work.get() < 2 {
            assert!((&mut parts).now_or_never().is_none());
            assert!((&mut step).now_or_never().is_none());
            sleep(Duration::from_millis(1)).await;
        }
        // They have nothing to wait for any more, but nobody comes back to them.
        sleep(2 * short).await;
        std::thread::sleep(limit);
        // Both before anything else gets the thread.
        let (parts, step) = tokio::join!(biased; parts, step);
        assert_eq!(parts.unwrap_err().kind(), ErrorKind::Stalled);
        assert_eq!(step.unwrap_err().kind(), ErrorKind::Stalled);
        Ok(())
    };
    let work = async |p: Process| {
        let job = Job::new("job", "1").stall_limit(limit);
        p.job(job, async |cx| work(&p, &cx).await).await
    };
    sim.process("a").start(work).await.error();
    assert_eq!((at_work.get(), went_on.get()), (2, 0));
}

/// The job puts the function of a part aside until its time is up. A step inside of the part goes on beside that and saves something,
/// which is too late for the part.
#[tokio::test(start_paused = true)]
async fn r15_a_late_save_does_not_bring_back_a_part_whose_time_was_up() {
    let sim = Sim::new(1);
    let went_on = Cell::new(false);
    let work = async |cx: Cx<SimTx>| {
        let secs = async |n| sleep(Duration::from_secs(n)).await;
        let inner = RefCell::new(None);
        let each = async |part: Part<SimTx>, _: i64| {
            secs(4).await;
            let step = part.step("inner");
            let slow = async move |_| {
                secs(3).await;
                Ok(())
            };
            *inner.borrow_mut() = Some(Box::pin(step.run(slow)));
            secs(1).await;
            went_on.set(true);
            Ok(())
        };
        let files = cx.step("files").parts(async || Ok(vec![1]));
        let mut aside = Box::pin(files.each(1, each));
        while inner.borrow().is_none() {
            let step = timeout(Duration::from_millis(100), &mut aside).await;
            assert!(step.is_err());
        }
        inner.take().expect("it is there").await?;
        assert_eq!(sim.elapsed().as_secs(), 7);
        secs(1).await;
        assert_eq!(aside.await.unwrap_err().kind(), ErrorKind::Stalled);
        Ok(())
    };
    let work = async |p: Process| {
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(5));
        p.job(job, work).await
    };
    sim.process("a").start(work).await.error();
    assert!(!went_on.get());
}

/// The second save comes after three seconds. The process stands still right after that, for three more. Then the function has two
/// seconds left, and not five.
#[tokio::test(start_paused = true)]
async fn r15_the_time_after_a_save_goes_by_while_the_process_stands_still() {
    let sim = Sim::new(1);
    let went_on = Cell::new(false);
    let work = async |cx: Cx<SimTx>| {
        let each = async |part: Part<SimTx>, _: i64| {
            for (name, secs) in [("one", 2), ("two", 1)] {
                sleep(Duration::from_secs(secs)).await;
                let write = async |tx: &mut SimTx| tx.insert("rows", secs as i64, "").await;
                part.step(name).tx(write).await?;
            }
            sleep(Duration::from_secs(3)).await;
            went_on.set(true);
            Ok(())
        };
        let files = cx.step("files").parts(async || Ok(vec![1]));
        files.each(1, each).await?;
        Ok(())
    };
    let work = async |p: Process| {
        let job = Job::new("job", "1").stall_limit(Duration::from_secs(5));
        p.job(job, work).await
    };
    let a = sim.process("a").on("commit", 2, Fault::FreezeAfter(3));
    let error = a.start(work).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error:?}");
    assert!(!went_on.get(), "{}", sim.log());
    assert_eq!(sim.keys("rows").len(), 2);
}

/// It cannot be cut off. Another run waits for the only room there is, and gets it when the time of the function is up.
#[test]
fn r15_a_function_that_keeps_its_thread_does_not_keep_its_room() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let run = |name: &str, work: fn(&mpsc::Receiver<()>), let_go: mpsc::Receiver<()>| {
        let (process, name) = (sim.process(name), name.to_string());
        std::thread::spawn(move || {
            let mut runtime = tokio::runtime::Builder::new_multi_thread();
            let runtime = runtime.worker_threads(2).enable_time().build().unwrap();
            let job = Job::new("job", name).lease(Duration::from_secs(1));
            let job = job.stall_limit(Duration::from_secs(1));
            let work = async |cx: Cx<SimTx>| {
                let work = async |_: &mut SimTx| {
                    work(&let_go);
                    Ok(())
                };
                Ok(cx.step("step").tx(work).await?)
            };
            runtime.block_on(job.run(&process, work)).map(drop)
        })
    };
    let (lets_go, let_go) = mpsc::channel();
    let keeps_its_thread = |let_go: &mpsc::Receiver<()>| {
        let told = let_go.recv_timeout(Duration::from_secs(60));
        told.expect("the other one did not come to its end");
    };
    let a = run("a", keeps_its_thread, let_go);
    std::thread::sleep(Duration::from_millis(500));
    let b = run("b", |_| {}, mpsc::channel().1);
    b.join().unwrap().expect("it has room now");
    lets_go.send(()).expect("it has let go already");
    let _ = a.join().expect("it was told to let go");
}

/// It keeps the only room there is, and the step it waits for needs one.
#[tokio::test(start_paused = true)]
async fn r15_a_function_that_waits_for_a_step_and_keeps_its_room_ends_after_an_hour() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let waits = async |tx: &mut SimTx| {
            let other = cx.step("other");
            tokio::select! {
                done = other.tx(async |tx| tx.insert("rows", 1, "").await) => Ok(done?),
                done = works_for(tx, 9000) => done,
            }
        };
        Ok(cx.step("step").tx(waits).await?)
    };
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error}");
    let took = sim.elapsed();
    assert!(took >= HOUR && took < HOUR + LEASE, "{took:?}");
}

/// The job puts the function of a step inside of a part aside, and the part ends without it. So the step is given back with the part,
/// and with it the only room there is.
#[tokio::test(start_paused = true)]
async fn r15_a_step_that_was_left_behind_gives_its_room_back() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let left_behind = RefCell::new(None);
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                let mut own = Box::pin(async move {
                    let secs = if is_first { 9000 } else { 10 };
                    let work = async |tx: &mut SimTx| works_for(tx, secs).await;
                    part.step("inner").tx(work).await
                });
                if is_first {
                    let done = timeout(Duration::from_secs(5), &mut own).await;
                    *left_behind.borrow_mut() = Some(own);
                    done?
                } else {
                    own.await
                }?;
                Ok(())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            assert_eq!(files.each(1, each).await.is_err(), is_first);
        }
        drop(left_behind);
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
    let took = sim.elapsed();
    assert!(took < Duration::from_secs(15) + AT_ONCE, "{took:?}");
}

/// A function runs another job, which gives up because it had no answer, or because its transaction was gone. The function has more time
/// than that job.
#[tokio::test(start_paused = true)]
async fn r19_what_another_job_has_given_up_can_work_the_next_time() {
    for vanishes in [false, true] {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let a = match vanishes {
            true => a,
            false => (1..=2).fold(a, |a, nth| a.on("commit", nth, Fault::HangBefore)),
        };
        let tries = Cell::new(0);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let run_another = async |_| {
                tries.set(tries.get() + 1);
                let work = async |cx: Cx<SimTx>| {
                    let work = async |tx: &mut SimTx| {
                        if vanishes && tries.get() == 1 {
                            vanish(&sim, tx).await?;
                        }
                        tx.insert("rows", 1, "").await
                    };
                    Ok(cx.step("step").tx(work).await?)
                };
                let another = Job::new("another", "1").patience(Duration::from_millis(1));
                Ok(p.job(another, work).await.map(drop)?)
            };
            Ok(cx.step("step").run(run_another).await?)
        };
        start(&a, work).await.completed();
        assert_eq!((tries.get(), sim.keys("rows")), (2, vec![1]), "{vanishes}");
    }
}

/// Something passes before a function waits for longer than a start tries again, and once more after that.
#[tokio::test(start_paused = true)]
async fn r19_the_wait_for_room_is_no_time_in_which_something_was_tried() {
    for writes in [false, true] {
        let sim = Sim::new(1);
        sim.set_rooms(1);
        let (failed, is_over, once_more) = (Cell::new(0), Cell::new(false), Cell::new(true));
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let short = async |tx: &mut SimTx| {
                if !is_over.get() || once_more.replace(false) {
                    failed.set(failed.get() + 1);
                    tx.fail(Cause::Passing).await?;
                }
                tx.insert("rows", 1, "").await
            };
            let first = async {
                let step = cx.step("short");
                if writes {
                    let write = step.read(records([1]));
                    write.write(async |tx, _| short(tx).await).await?;
                } else {
                    step.tx(short).await?;
                }
                Ok::<_, Error>(())
            };
            let long = async |tx: &mut SimTx| {
                assert!(failed.get() > 0, "it was not tried before");
                works_for(tx, 600).await?;
                is_over.set(true);
                Ok(())
            };
            let second = async {
                sleep(Duration::from_millis(100)).await;
                cx.step("long").tx(long).await
            };
            tokio::try_join!(first, second)?;
            Ok(())
        };
        start(&sim.process("a"), work).await.completed();
        assert_eq!(sim.keys("rows"), [1], "{writes}");
        assert!(!once_more.get(), "it was not tried again after that");
    }
}

/// The function of another step has all the room there is. What goes out beside it is noted and saved all the same.
#[tokio::test(start_paused = true)]
async fn r15_what_was_sent_is_saved_although_functions_have_all_the_room() {
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let long = cx.step("long").tx(async |tx| works_for(tx, 600).await);
        let mails = cx.step("mails").read(records(1..=3)).chunks(1);
        let send = async |items: &[i64], again| {
            assert!(sim.elapsed() < AT_ONCE, "it has waited for the function");
            p.deliver(items, again).await
        };
        tokio::try_join!(long, mails.send(Doubt::Record, send))?;
        Ok(())
    };
    start(&sim.process("a"), work).await.completed();
    let sent: Vec<_> = sim
        .sent()
        .iter()
        .map(|sent| (sent.item, sent.again))
        .collect();
    assert_eq!(sent, [(1, false), (2, false), (3, false)]);
}

/// Nothing is lost if the function does not begin any more.
#[tokio::test(start_paused = true)]
async fn r29_a_part_that_waits_for_room_ends_at_once_after_the_wish_to_stop() {
    for writes in [false, true] {
        let sim = Sim::new(1);
        sim.set_rooms(1);
        let first = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                cx.step("long")
                    .tx(async |tx| works_for(tx, 600).await)
                    .await?;
                Ok(())
            };
            p.job(Job::new("other", "1"), work).await
        };
        let second = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                if writes {
                    let write = cx.step("step").read(records([1]));
                    write
                        .write(async |tx, _| tx.insert("rows", 1, "").await)
                        .await?;
                } else {
                    let insert = async |tx: &mut SimTx| tx.insert("rows", 1, "").await;
                    cx.step("step").tx(insert).await?;
                }
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let (a, b) = (sim.process("a"), sim.process("b"));
        let waits = async {
            sleep(AT_ONCE).await;
            let asked = async {
                sleep(LEASE).await;
                b.stop();
            };
            let (end, ()) = tokio::join!(b.start(second), asked);
            assert_eq!(end.error().kind(), ErrorKind::Stopped);
            assert!(sim.elapsed() < LEASE + 2 * AT_ONCE, "{:?}", sim.elapsed());
        };
        tokio::join!(async { a.start(first).await.completed() }, waits);
        sim.process("c").start(second).await.completed();
        assert_eq!(sim.keys("rows"), [1]);
    }
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! {
        r15_a_function_whose_transaction_is_gone_is_called_again
    }
}
