//! Starts that come to nothing, one after the other: the rule R37.

use batchwright::store::{Ending, Store};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Report, Result, passing};
use batchwright_testkit::events::Events;
use batchwright_testkit::explore::Explorer;
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::time::Duration;
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);
/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);

fn job(most: u32) -> Job {
    Job::new("job", "1").max_starts(most)
}

/// What a start does with the numbers from 1 to 12.
#[derive(Clone, Copy, PartialEq)]
enum What {
    /// Its first function fails.
    Fails,
    /// It fails after so many chunks of three were saved.
    FailsAfter(i64),
    /// Its process dies before anything is saved.
    Dies,
    /// It is asked to stop before anything is saved.
    Stops,
    /// It is begun with other parameters.
    HasOthers,
    Works,
}

/// A start, and whether any function of the job was called in it.
async fn start(sim: &Sim, job: Job, what: What) -> (End<Report<()>>, bool) {
    let (p, was_called) = (sim.process("p"), Cell::new(false));
    let p = match what {
        What::Dies => p.on("written", 1, Fault::DieBefore),
        What::Stops => p.on("written", 1, Fault::Stop),
        _ => p,
    };
    let job = job.params(&i32::from(what == What::HasOthers));
    let chunks = Cell::new(0);
    let work = async |cx: Cx<SimTx>, p: Process| {
        was_called.set(true);
        let load = cx.step("load").read(p.numbers(1..=12)).chunks(3);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            for n in items {
                tx.insert("rows", *n, "").await?;
            }
            p.point("written").await?;
            chunks.set(chunks.get() + 1);
            match what {
                What::Fails => Err("there is no disk".into()),
                What::FailsAfter(some) if chunks.get() > some => Err("the disk is full".into()),
                // It is not tried again after the wish to stop.
                What::Stops => Err(passing("not now")),
                _ => Ok(()),
            }
        };
        load.write(write).await?;
        Ok(())
    };
    let end = p.start(async |p| p.job(job, async |cx| work(cx, p.clone()).await).await);
    (end.await, was_called.get())
}

/// One that is refused because of this. Nothing was called, and the row says so.
async fn is_given_up(sim: &Sim, most: u32) -> Error {
    let (end, was_called) = start(sim, job(most), What::Works).await;
    let error = end.error();
    assert_eq!(error.kind(), ErrorKind::GivenUp, "{error:?}");
    assert!(!was_called, "it has begun all the same");
    let last = sim.starts().pop().expect("it is written down");
    let why = last.failure.expect("it says why");
    assert_eq!((last.ending, why), (Some("refused"), format!("{error:?}")));
    error
}

/// After three that have failed no other one begins, however often somebody tries, and each says why. Once somebody has called `unblock`
/// there are three more. Nobody asks for a run that is completed.
#[tokio::test(start_paused = true)]
async fn r37_a_start_is_refused_after_so_many_that_came_to_nothing() {
    let (events, sim) = (Events::new(), Sim::new(1));
    for _ in 0..2 {
        for _ in 0..3 {
            let (end, was_called) = start(&sim, job(3), What::Fails).await;
            assert_eq!(end.error().kind(), ErrorKind::Function);
            assert!(was_called);
        }
        for _ in 0..3 {
            let error = is_given_up(&sim, 3).await;
            assert_eq!(error.exit_code(), 78);
            assert_eq!(
                format!("{error:?}"),
                "the last 3 starts of the run `1` of `job` came to nothing, and no other one begins (`max_starts`). Once the \
                 reason is gone, call `unblock` and start it again: the last one has failed: step `load`: cannot write the \
                 chunk from 1 to 3: there is no disk"
            );
        }
        sim.unblock("job", "1").await.unwrap();
    }
    assert_eq!(events.with("WARN the start has failed").len(), 12);
    start(&sim, job(3), What::Works).await.0.completed();
    assert_eq!(sim.keys("rows"), (1..=12).collect::<Vec<_>>());
    let report = start(&sim, job(1), What::Fails).await.0.ok();
    assert!(report.already_completed);
}

/// Without the setting there is no limit, and a start without it does not care what others have set.
#[tokio::test(start_paused = true)]
async fn r37_only_a_start_with_the_setting_looks_at_the_others() {
    let sim = Sim::new(1);
    for _ in 0..30 {
        let (end, _) = start(&sim, Job::new("job", "1"), What::Fails).await;
        assert_eq!(end.error().kind(), ErrorKind::Function);
    }
    is_given_up(&sim, 30).await;
    let (end, _) = start(&sim, job(31), What::Fails).await;
    assert_eq!(end.error().kind(), ErrorKind::Function);
    is_given_up(&sim, 31).await;
    let job = Job::new("job", "1");
    start(&sim, job, What::Works).await.0.completed();
}

/// Its process counts as alive until the lease is over, so the next ones still begin. After that it counts as one that came to nothing.
#[tokio::test(start_paused = true)]
async fn r37_starts_that_vanish_count_once_their_lease_is_over() {
    let sim = Sim::new(1);
    assert!(start(&sim, job(2), What::Dies).await.0.died());
    sleep(LEASE + SECOND).await;
    assert!(start(&sim, job(2), What::Dies).await.0.died());
    // Its part cannot be had yet, and the first function of this one is called after the lease.
    let (end, was_called) = start(&sim, job(2), What::Fails).await;
    assert!(was_called && end.error().kind() == ErrorKind::Function);
    let error = is_given_up(&sim, 2).await;
    let why = "the last one has failed: step `load`: cannot write the chunk from 1 to 3: there is no disk";
    assert!(format!("{error:?}").ends_with(why), "{error:?}");
    sim.unblock("job", "1").await.unwrap();
    for _ in 0..2 {
        assert!(start(&sim, job(2), What::Dies).await.0.died());
        sleep(LEASE * 2).await;
    }
    let error = is_given_up(&sim, 2).await;
    let why = "the last one has vanished (p)";
    assert!(format!("{error:?}").ends_with(why), "{error:?}");
}

/// Each start gets a little further, also if it is only a step inside of a part. Nobody gives such a run up.
#[tokio::test(start_paused = true)]
async fn r37_whatever_is_saved_begins_the_count_anew() {
    let sim = Sim::new(1);
    for _ in 0..3 {
        let (end, _) = start(&sim, job(1), What::FailsAfter(1)).await;
        assert_eq!(end.error().kind(), ErrorKind::Function);
    }
    let report = start(&sim, job(1), What::Works).await.0.ok();
    assert_eq!(report.counts.written, 12);

    // This one has saved something and failed. The next one saves nothing, and then there is one that came to nothing.
    let sim = Sim::new(1);
    for what in [What::FailsAfter(2), What::Fails] {
        let (end, _) = start(&sim, job(1), what).await;
        assert_eq!(end.error().kind(), ErrorKind::Function);
    }
    is_given_up(&sim, 1).await;

    let sim = Sim::new(1);
    let days = RefCell::new(vec![1, 2, 3, 4]);
    let day = async |sim: &Sim| {
        let work = async |cx: Cx<SimTx>| {
            let split = cx.step("days").parts(async || Ok(vec![()]));
            let each = async |part: Part<SimTx>, ()| {
                for day in 1..=4 {
                    let has_failed = || days.borrow().first().is_some_and(|next| day > *next);
                    let work = async |tx: &mut SimTx| match has_failed() {
                        true => Err("there is no such day yet".into()),
                        false => tx.insert("days", day, "").await,
                    };
                    part.step(format!("day {day}")).tx(work).await?;
                }
                Ok(())
            };
            Ok(split.each(1, each).await?)
        };
        let p = sim.process("p");
        p.start(async |p| p.job(job(1), work).await).await
    };
    for _ in 0..3 {
        assert_eq!(day(&sim).await.error().kind(), ErrorKind::Function);
        days.borrow_mut().remove(0);
    }
    day(&sim).await.completed();
    assert_eq!(sim.keys("days"), [1, 2, 3, 4]);
}

/// They say nothing about the job. There can be hundreds of them, because a scheduler goes on with a run that was given up.
#[tokio::test(start_paused = true)]
async fn r37_starts_that_were_stopped_or_refused_do_not_count() {
    let sim = Sim::new(1);
    let fails = async || {
        let (end, _) = start(&sim, job(2), What::Fails).await;
        assert_eq!(end.error().kind(), ErrorKind::Function);
    };
    fails().await;
    for _ in 0..3 {
        let (end, _) = start(&sim, job(2), What::Stops).await;
        assert_eq!(end.error().kind(), ErrorKind::Stopped);
        let (end, _) = start(&sim, job(2), What::HasOthers).await;
        assert_eq!(end.error().kind(), ErrorKind::Changed);
    }
    fails().await;
    for _ in 0..300 {
        is_given_up(&sim, 2).await;
    }
    // Who asks for more than there were can begin.
    let (end, _) = start(&sim, job(3), What::Fails).await;
    assert_eq!(end.error().kind(), ErrorKind::Function);
}

/// Two that begin at the same moment use up two. One that joins is refused although another one is at work, and can begin once that one has
/// saved something.
#[tokio::test(start_paused = true)]
async fn r37_each_process_is_a_start() {
    let sim = Sim::new(1);
    let two = tokio::join!(
        start(&sim, job(2), What::Fails),
        start(&sim, job(2), What::Fails)
    );
    for (end, _) in [two.0, two.1] {
        assert_eq!(end.error().kind(), ErrorKind::Function);
    }
    is_given_up(&sim, 2).await;

    let works = async {
        let work = async |cx: Cx<SimTx>| {
            let first = async |tx: &mut SimTx| {
                sleep(10 * SECOND).await;
                tx.insert("rows", 0, "").await
            };
            cx.step("first").before("load").tx(first).await?;
            sleep(10 * SECOND).await;
            Ok(())
        };
        let p = sim.process("a");
        let job = Job::new("job", "1").params(&0);
        p.start(async |p| p.job(job, work).await).await
    };
    let joins = async {
        sleep(SECOND).await;
        is_given_up(&sim, 2).await;
        sleep(12 * SECOND).await;
        let p = sim.process("b");
        let job = job(2).params(&0);
        p.start(async |p| p.job(job, async |_| Ok(())).await).await
    };
    let (works, joins) = tokio::join!(works, joins);
    // The step that has failed twice is not done, and neither of them comes to it. But both have begun.
    for end in [works, joins] {
        assert_eq!(end.error().kind(), ErrorKind::Unfinished);
    }
}

/// Its process was frozen before it had the answer, for so long that it counts as gone itself by then.
#[tokio::test(start_paused = true)]
async fn r37_a_start_does_not_count_itself() {
    let sim = Sim::new(1);
    let p = sim.process("p").on("starts", 1, Fault::FreezeBefore(60));
    let works = async |p: Process| p.job(job(1), async |cx| copy(cx, &p).await).await;
    p.start(works).await.completed();
    assert_eq!(sim.starts().len(), 1);
}

/// One with a thread of its own asks like any other. This is in real time.
#[tokio::test]
async fn r37_a_job_beside_other_work_is_refused_as_well() {
    let sim = Sim::new(1);
    let job = async || {
        let fails = async |_: Cx<SimTx>| Err::<(), _>("there is no disk".into());
        let ended = job(1).spawn(&sim.process("p"), fails).await;
        ended.unwrap_err().kind()
    };
    assert_eq!(job().await, ErrorKind::Function);
    assert_eq!(job().await, ErrorKind::GivenUp);
}

/// Those of an earlier round have nothing to do with this one.
#[tokio::test(start_paused = true)]
async fn r37_a_new_round_begins_the_count_anew() {
    let sim = Sim::new(1);
    for _ in 0..2 {
        let (end, _) = start(&sim, job(1), What::Fails).await;
        assert_eq!(end.error().kind(), ErrorKind::Function);
        is_given_up(&sim, 1).await;
        sim.abandon("job", "1").await.unwrap();
        let (end, _) = start(&sim, job(1), What::Works).await;
        assert_eq!(end.error().kind(), ErrorKind::Abandoned);
        sim.again("job", "1").await.unwrap();
    }
    start(&sim, job(1), What::Works).await.0.completed();
}

/// What the error says goes through the functions of the job for that, like every other text.
#[tokio::test(start_paused = true)]
async fn r37_the_error_shows_what_the_job_allows() {
    let sim = Sim::new(1);
    let job = || {
        let job = job(1).mask_data(|_| "a customer".into());
        job.mask(|text| text.replace("there is no disk", "***"))
    };
    start(&sim, job(), What::Fails).await.0.error();
    let error = start(&sim, job(), What::Works).await.0.error();
    assert_eq!(
        format!("{error:?}"),
        "the last start of the run `a customer` of `job` came to nothing, and no other one begins (`max_starts`). Once the \
         reason is gone, call `unblock` and start it again: the last one has failed: step `load`: cannot write the chunk from \
         \"a customer\" to \"a customer\": ***"
    );
}

#[tokio::test(start_paused = true)]
async fn r30_a_limit_of_no_starts_is_refused() {
    let sim = Sim::new(1);
    let (end, was_called) = start(&sim, job(0), What::Works).await;
    let error = end.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert!(error.to_string().contains("max_starts(0)"), "{error}");
    assert!(!was_called && sim.runs().is_empty());
}

async fn copy(cx: Cx<SimTx>, p: &Process) -> Result<()> {
    let load = cx.step("load").read(p.numbers(1..=12)).chunks(3);
    let write = async |tx: &mut SimTx, items: &[i64]| {
        for n in items {
            tx.insert("rows", *n, "").await?;
        }
        p.point("written").await
    };
    load.write(write).await?;
    Ok(())
}

/// Three starts that have failed, and after them one that has saved something and was stopped. So the next one has to ask for everything that
/// decides it, and begins.
async fn goes_on(p: Process) -> Result<Report<()>, Error> {
    let sim = p.sim().clone();
    if sim.keys("begun").is_empty() {
        sim.put("begun", 1, "");
        for id in 1..=3 {
            let opened = sim.open("job", "1", &Value::Null, id, LEASE, false);
            let run = opened.await.expect("the run cannot be opened").run;
            let ending = Ending::Failed("it is broken".into());
            let ended = sim.finish(run, id, &ending, &[]).await;
            ended.expect("the start cannot end");
        }
        let first = sim.process("first").on("written", 1, Fault::Stop);
        let job = Job::new("job", "1");
        let first = first.start(async |p| p.job(job, async |cx| copy(cx, &p).await).await);
        assert_eq!(first.await.error().kind(), ErrorKind::Stopped);
        // No failover takes back what was there before.
        sim.put("ready", 1, "");
    }
    while sim.keys("ready").is_empty() {
        sleep(SECOND / 100).await;
    }
    p.job(job(3), async |cx| copy(cx, &p).await).await
}

/// The questions before the start can fail, hang, or come when the process dies, and so can everything after them. The run goes on.
#[test]
fn r37_nothing_goes_wrong_with_the_questions_before_a_start() {
    let check = |sim: &Sim, _: &_| {
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, (1..=12).collect::<Vec<_>>());
    };
    Explorer::new(goes_on, check).pairs(1500).run();
    Explorer::new(goes_on, check).pairs(300).processes(2).run();
}
