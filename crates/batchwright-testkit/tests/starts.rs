//! How a start ends after the wish to stop, which ones are refused, and what others see of the data: the rules R5, R29, R30 and R31.

use batchwright::store::{Fut, Store};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Progress, Report, Result, passing};
use batchwright_testkit::around::{Around, Hook, Silence};
use batchwright_testkit::events::Events;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::Cell;
use std::future::pending;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);
/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);
/// What these jobs have after the wish to stop.
const WITHIN: Duration = Duration::from_secs(20);

async fn insert_all(tx: &mut SimTx, table: &str, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert(table, *n, "").await?;
    }
    Ok(())
}

/// A job in which the function at this place never comes to its end, if it hangs. In front of that is a step that is done.
async fn hangs(job: Job, p: Process, place: &str, is_there: bool) -> Result<Report<()>, Error> {
    let never = async |here: &str| match is_there && here == place {
        true => pending().await,
        false => Ok::<_, batchwright::BoxError>(()),
    };
    let work = async |cx: Cx<SimTx>| {
        let first = cx.step("first");
        first.tx(async |tx| tx.insert("rows", 0, "").await).await?;
        cx.each_start("token", async || never("each_start").await)
            .await?;
        cx.step("run").run(async |_| never("run").await).await?;
        let tx = async |tx: &mut SimTx| {
            tx.insert("rows", 1, "").await?;
            never("tx").await
        };
        cx.step("tx").tx(tx).await?;
        let load = cx.step("load").read(p.numbers(2..=7)).chunks(3);
        let load = load.map(async |n| {
            if n == 5 {
                never("map").await?;
            }
            Ok(n)
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            insert_all(tx, "rows", items).await?;
            if items.contains(&5) {
                never("write").await?;
            }
            Ok(())
        };
        load.write(write).await?;
        let mails = cx.step("mails").read(p.numbers(1..=4)).chunks(2);
        let send = async |items: &[i64], again| {
            p.deliver(items, again).await?;
            if items.contains(&3) {
                never("send").await?;
            }
            Ok(())
        };
        mails.send(Doubt::Record, send).await?;
        let split = async || {
            never("split").await?;
            Ok(vec![8, 9])
        };
        let each = async |part: Part<SimTx>, n: i64| {
            let inner = async |tx: &mut SimTx| {
                tx.insert("rows", n, "").await?;
                if n == 9 {
                    never("inner").await?;
                }
                Ok(())
            };
            Ok(part.step("inner").tx(inner).await?)
        };
        cx.step("files").parts(split).each(2, each).await?;
        never("job").await
    };
    p.job(job, work).await
}

/// Each of them is cut off after nine tenths of the time, and named. Its transaction is undone, its part given back, and the end of the start
/// noted. The next start goes on at once, and everything is there once.
#[tokio::test(start_paused = true)]
async fn r29_what_takes_too_long_after_the_wish_to_stop_is_cut_off() {
    let places = [
        ("each_start", "the function for `token`"),
        ("run", "step `run`"),
        ("tx", "step `tx`"),
        ("map", "step `load`"),
        ("write", "step `load`"),
        ("send", "step `mails`"),
        ("split", "the function for `files`"),
        ("inner", "step `files[1] > inner`"),
        ("job", "the function of the job"),
    ];
    for (place, name) in places {
        let (events, sim) = (Events::new(), Sim::new(1));
        let p = sim.process("a");
        let stop = async {
            sleep(5 * SECOND).await;
            p.stop();
        };
        let job = || Job::new("job", "1").stop_within(WITHIN);
        let end = p.start(async |p| hangs(job(), p, place, true).await);
        let (end, ()) = tokio::join!(end, stop);
        let (error, took) = (end.error(), sim.elapsed());
        assert_eq!(error.kind(), ErrorKind::Stopped, "{place}: {error:?}");
        let why = format!(
            "the start was asked to stop: {name} did not come to an end in time, and was cut off (`stop_within`, 20s)"
        );
        assert_eq!(format!("{error:?}"), why);
        assert!(
            took >= 23 * SECOND && took < 23 * SECOND + SECOND / 2,
            "{place}: {took:?}"
        );
        let start = sim.starts().remove(0);
        assert_eq!((start.ending, start.failure), (Some("stopped"), Some(why)));
        let said = events.with("the start was stopped");
        assert!(said.len() == 1 && said[0].starts_with("WARN"), "{said:?}");

        let next = sim.process("b");
        let next = next.start(async |p| hangs(job(), p, place, false).await);
        next.await.completed();
        assert!(sim.elapsed() < took + SECOND, "{place}: {}", sim.log());
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, (0..=9).collect::<Vec<_>>(), "{place}");
        // Nobody knows whether the two mails have arrived.
        let doubts = sim.rejects().iter().filter(|r| r.kind == "doubt").count();
        assert_eq!(doubts, if place == "send" { 2 } else { 0 }, "{place}");
        let sent = Vec::from_iter(sim.sent().iter().map(|sent| sent.item));
        assert_eq!(sent, [1, 2, 3, 4], "{place}");
    }
}

/// The chunks beside each other need 16 seconds, which is more than half a lease. They have nine tenths of the time of the job, so both are
/// finished, and nothing went wrong.
#[tokio::test(start_paused = true)]
async fn r29_the_chunks_have_the_time_that_was_set() {
    for (within, is_done) in [(Some(20), true), (None, false)] {
        let (events, sim) = (Events::new(), Sim::new(1));
        let p = sim.process("a");
        let work = async |cx: Cx<SimTx>| {
            let write = async |name: &'static str, secs: u64| {
                let load = cx.step(name).read(p.numbers(1..=4)).chunks(2);
                let load = load.map(async |n| {
                    sleep(Duration::from_secs(secs)).await;
                    Ok(n)
                });
                let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, name, items).await;
                load.write(write).await
            };
            tokio::try_join!(write("quick", 1), write("slow", 9))?;
            Ok(())
        };
        let job = Job::new("job", "1");
        let job = match within {
            Some(secs) => job.stop_within(Duration::from_secs(secs)),
            None => job,
        };
        let stop = async {
            sleep(SECOND).await;
            p.stop();
        };
        let (end, ()) = tokio::join!(p.start(async |p| p.job(job, work).await), stop);
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
        assert_eq!(sim.keys("quick"), [1, 2]);
        assert_eq!(sim.keys("slow").len(), if is_done { 2 } else { 0 });
        let said = events.with("the start was stopped");
        assert!(said[0].starts_with("INFO"), "{said:?}");
    }
}

/// From some moment on the database does not answer any more. Whenever that is, and whatever the start is doing, it has ended when the time
/// is over. Without the setting it can take several leases.
#[tokio::test(start_paused = true)]
async fn r29_a_start_ends_in_time_although_nobody_answers() {
    for silent_after in [0, 2, 40, 300, 1_500, 4_000, 7_990, 8_010, 8_100] {
        for stops_after in [1_000, 4_500, 8_050] {
            let sim = Sim::new(1);
            let store = Around::new(sim.process("a"), Silence::default());
            let (stop, asked) = tokio::sync::oneshot::channel::<()>();
            let job = Job::new("job", "1").stop_within(WITHIN).stop_on(async {
                asked.await.expect("it is sent, or kept until the end");
            });
            let work = async |cx: Cx<SimTx>| {
                let load = cx.step("load").read(sim.process("s").numbers(1..=7));
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    sleep(SECOND).await;
                    insert_all(tx, "rows", items).await
                };
                load.chunks(1).write(write).await?;
                sleep(SECOND).await;
                Ok(())
            };
            let silent = async {
                sleep(Duration::from_millis(silent_after)).await;
                store.hook.begin();
            };
            let stops = async {
                sleep(Duration::from_millis(stops_after)).await;
                let _ = stop.send(());
            };
            let end = async {
                let end = job.run(&store, work).await;
                (end, sim.elapsed())
            };
            let ((end, took), (), ()) = tokio::join!(end, silent, stops);
            let what = format!("silent after {silent_after}, asked after {stops_after}: {took:?}");
            if let Ok(report) = end {
                // It was done before one or the other.
                assert!(!report.already_completed && took < 9 * SECOND, "{what}");
                continue;
            }
            let most = Duration::from_millis(stops_after) + WITHIN;
            assert!(took < most + SECOND / 20, "{what}");
            assert_eq!(end.unwrap_err().kind(), ErrorKind::Stopped, "{what}");
        }
    }
}

/// The calls with this name never have an answer.
#[derive(Debug, Clone)]
struct Hangs(&'static str);

impl Hook for Hangs {
    fn call<'a, T: Send + 'a>(&'a self, name: &'static str, call: Fut<'a, T>) -> Fut<'a, T> {
        match name == self.0 {
            true => Box::pin(pending()),
            false => call,
        }
    }
}

/// Before the function of the job is called, or because the run is completed, so that it is not called.
#[tokio::test(start_paused = true)]
async fn r29_a_start_ends_in_time_although_it_never_began_its_work() {
    // Less than any of these calls may take.
    let within = 2 * SECOND;
    for (hangs, ending) in [
        ("open", None),
        ("beat", Some("stopped")),
        ("steps", Some("completed")),
    ] {
        let sim = Sim::new(1);
        let job = || Job::new("job", "1").stop_within(within);
        let work = async |_: Cx<SimTx>| Ok(());
        if hangs == "steps" {
            let first = sim.process("first");
            first
                .start(async |p| p.job(job(), work).await)
                .await
                .completed();
        }
        let store = Around::new(sim.process("a"), Hangs(hangs));
        let job = job().stop_on(async { sleep(SECOND).await });
        let began = sim.elapsed();
        let error = job.run(&store, work).await.unwrap_err();
        let took = sim.elapsed() - began;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{hangs}: {error:?}");
        let why = "the database has not answered until the time of `stop_within` was over";
        assert!(format!("{error:?}").ends_with(why), "{hangs}: {error:?}");
        assert!(took < SECOND + within, "{hangs}: {took:?}");
        let noted = sim.starts().last().and_then(|start| start.ending);
        assert_eq!(noted, ending, "{hangs}");
    }
}

/// The database is away when the time for the work is over, and comes back a moment before the rest of it is.
#[tokio::test(start_paused = true)]
async fn r29_the_end_of_a_start_is_noted_as_long_as_there_is_time() {
    let sim = Sim::new(1);
    let p = sim.process("a");
    let meanwhile = async {
        sleep(SECOND).await;
        p.stop();
        sleep(17 * SECOND).await;
        // The work is cut off after 18 seconds.
        sim.outage(2);
    };
    let job = Job::new("job", "1").stop_within(WITHIN + SECOND);
    let end = p.start(async |p| hangs(job, p, "run", true).await);
    let (end, ()) = tokio::join!(end, meanwhile);
    assert_eq!(end.error().kind(), ErrorKind::Stopped);
    assert_eq!(sim.starts()[0].ending, Some("stopped"), "{}", sim.log());
}

/// The job is done just in time, but this cannot be noted. Then there is time left to note that the start was stopped.
#[tokio::test(start_paused = true)]
async fn r29_a_start_that_cannot_note_that_the_job_is_done_was_stopped() {
    for hangs in [1, 2] {
        let sim = Sim::new(1);
        let a = (1..=hangs).fold(sim.process("a"), |a, nth| {
            a.on("finish", nth, Fault::HangBefore)
        });
        let work = async |cx: Cx<SimTx>| {
            let slow = async |_| {
                a.stop();
                sleep(17 * SECOND + SECOND * 9 / 10).await;
                Ok(())
            };
            Ok(cx.step("slow").run(slow).await?)
        };
        let job = Job::new("job", "1").stop_within(WITHIN);
        let end = a.start(async |p| p.job(job, work).await).await;
        assert!(sim.elapsed() < WITHIN + SECOND / 20, "{:?}", sim.elapsed());
        let ending = sim.starts()[0].ending;
        if hangs == 1 {
            // The second try has worked.
            end.completed();
            assert_eq!(ending, Some("completed"));
        } else {
            assert_eq!(end.error().kind(), ErrorKind::Stopped);
            assert_eq!(ending, Some("stopped"));
        }
    }
}

/// It counts for the time after the wish to stop, and not before that.
#[tokio::test(start_paused = true)]
async fn r29_the_time_begins_with_the_wish_to_stop() {
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        let slow = async |_| {
            sleep(100 * SECOND).await;
            Ok(())
        };
        Ok(cx.step("slow").run(slow).await?)
    };
    let job = Job::new("job", "1").stop_within(SECOND);
    let a = sim.process("a");
    a.start(async |p| p.job(job, work).await).await.completed();
}

#[tokio::test(start_paused = true)]
async fn r30_no_time_after_the_wish_to_stop_is_refused() {
    let sim = Sim::new(1);
    for (time, is_refused) in [
        (Duration::ZERO, true),
        (Duration::from_nanos(1), false),
        (Duration::MAX, false),
    ] {
        let work = async |cx: Cx<SimTx>| Ok(cx.step("one").run(async |_| Ok(())).await?);
        let job = Job::new("job", "1").stop_within(time);
        let a = sim.process("a");
        let end = a.start(async |p| p.job(job, work).await).await;
        match is_refused {
            true => assert_eq!(end.error().kind(), ErrorKind::Misuse),
            false => end.completed(),
        }
    }
}

/// Writes three chunks, and has functions that take longer than the time after the wish to stop. Each start has ended when that is over.
async fn takes_long(p: Process) -> Result<Report<()>, Error> {
    let within = 2 * SECOND;
    let asked = Arc::new(Mutex::new(None));
    let stop = {
        let (p, asked) = (p.clone(), Arc::clone(&asked));
        async move {
            p.stopped().await;
            *asked.lock().unwrap() = Some(p.sim().elapsed());
        }
    };
    let long = async |name: &'static str| {
        p.point(name).await?;
        sleep(4 * SECOND).await;
        p.point(name).await
    };
    let work = async |cx: Cx<SimTx>| {
        let load = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            sleep(SECOND).await;
            insert_all(tx, "rows", items).await?;
            p.point("written").await
        };
        load.write(write).await?;
        cx.step("run").run(async |_| long("run").await).await?;
        let files = cx.step("files").parts(async || Ok(vec![8, 9]));
        let each = async |part: Part<SimTx>, n: i64| {
            let inner = async |tx: &mut SimTx| {
                tx.insert("rows", n, "").await?;
                long("inner").await
            };
            Ok(part.step("inner").tx(inner).await?)
        };
        files.each(2, each).await?;
        Ok(())
    };
    let job = Job::new("job", "1").stop_within(within).stop_on(stop);
    let ended = job.run(&p, work).await;
    if let Some(asked) = *asked.lock().unwrap() {
        let took = p.sim().elapsed() - asked;
        assert!(took < within + SECOND / 10, "it took {took:?} to stop");
    }
    ended
}

/// The stop comes at any moment, in one process or in two, and the calls after that may hang. Every start ends in time, nobody waits for a
/// lease of somebody who was stopped, and everything is done once.
#[test]
fn r29_a_start_that_is_cut_off_leaves_nothing_behind() {
    let check = |sim: &Sim, case: &Case| {
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, (1..=9).collect::<Vec<_>>());
        if case.faults.iter().all(|f| f.fault == Fault::Stop) {
            assert!(sim.elapsed() < LEASE, "it took {:?}", sim.elapsed());
        }
    };
    let stops = Explorer::new(takes_long, check).faults([Fault::Stop]);
    stops.pairs(200).run();
    let stops = Explorer::new(takes_long, check).faults([Fault::Stop]);
    stops.pairs(200).processes(2).run();
    let hangs = [Fault::Stop, Fault::HangBefore, Fault::HangAfter];
    let hangs = Explorer::new(takes_long, check).faults(hangs);
    hangs.pairs(1000).run();
}

// ----- R5, starts that are refused -----

/// Other parameters, and a run that was given up. They have done nothing, and whoever looks for starts that have failed does not want to see
/// them.
#[tokio::test(start_paused = true)]
async fn r5_a_start_that_is_refused_has_not_failed() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let fails = Cell::new(true);
    let start = async |name: &str, params: i32| {
        let work = async |cx: Cx<SimTx>| {
            let works = async |_| match fails.replace(false) {
                true => Err("not today".into()),
                false => Ok(()),
            };
            Ok(cx.step("one").run(works).await?)
        };
        let job = Job::new("job", "1").params(&params);
        let job = job.mask(|text| text.replace("begun with 1", "begun with ***"));
        let p = sim.process(name);
        p.start(async |p| p.job(job, work).await).await
    };
    assert_eq!(start("a", 1).await.error().kind(), ErrorKind::Function);
    let error = start("b", 2).await.error();
    assert_eq!(error.kind(), ErrorKind::Changed);
    assert!(format!("{error:?}").contains("begun with 1, not with 2"));
    let starts = sim.starts();
    let ends = Vec::from_iter(starts.iter().map(|start| start.ending));
    assert_eq!(ends, [Some("failed"), Some("refused")]);
    let why = starts[1].failure.as_deref().expect("it was refused");
    assert!(why.contains("was begun with ***, not with 2"), "{why}");
    // Whoever has the log only hears of it in the same way.
    assert_eq!(events.with("WARN the start has failed").len(), 2);
    start("c", 1).await.completed();

    // The start of this one is in the database, but the answer was lost, and when it asks again the run was given up.
    let sim = Sim::new(1);
    let a = sim.process("a").on("open", 1, Fault::HangAfter);
    let job = async |p: Process| p.job(Job::new("job", "1"), async |_| Ok(())).await;
    let gives_up = async {
        sleep(SECOND).await;
        sim.abandon("job", "1").await.unwrap();
    };
    let (end, ()) = tokio::join!(a.start(job), gives_up);
    assert_eq!(end.error().kind(), ErrorKind::Abandoned);
    let start = &sim.starts()[0];
    assert_eq!(start.ending, Some("refused"), "{}", sim.log());
    let why = "the run `1` of `job` was given up. `again` begins it anew";
    assert_eq!(start.failure.as_deref(), Some(why));
}

// ----- R31, what others see of the data -----

/// The key of the run is the address of somebody, and so is where an item was read. The tables have both, because nobody could go on without
/// them. The log and the errors do not, and the function that watches the job gets everything.
#[tokio::test(start_paused = true)]
async fn r31_the_key_and_the_positions_are_shown_as_the_job_wants_it() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let keys = Arc::new(Mutex::new(vec![]));
    let program = async |p: Process, params: i32| {
        let told = Arc::clone(&keys);
        let job = Job::new("export", "kim@example.org").params(&params);
        let job = job.mask_data(|data| match data.parse::<i64>() {
            Ok(n) => (n * 1000).to_string(),
            Err(_) => data.replace("kim", "***"),
        });
        let job = job.watch(move |new: &Progress| told.lock().unwrap().push(new.key.clone()));
        let work = async |cx: Cx<SimTx>| {
            let load = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            load.write(async |tx, items| insert_all(tx, "rows", items).await)
                .await?;
            Ok(())
        };
        p.job(job, work).await
    };
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(async |p| program(p, 1).await).await.died());
    let b = sim.process("b");
    let error = b.start(async |p| program(p, 2).await).await.error();
    let why = "the run `***@example.org` of `export` was begun with 1, not with 2";
    assert!(error.to_string().starts_with(why), "{error}");
    let c = sim.process("c");
    c.start(async |p| program(p, 1).await).await.completed();

    let spans = events.with("SPAN job");
    assert_eq!(spans, ["SPAN job job=export key=***@example.org"; 3]);
    assert!(events.with("kim").is_empty());
    let taken = events.with("goes on with a part");
    assert!(taken[0].ends_with("position=3000"), "{taken:?}");
    let saved = events.with("DEBUG saved");
    assert!(saved[0].contains("position=3000"), "{saved:?}");
    assert_eq!(sim.runs()[0].key, "kim@example.org");
    assert_eq!(sim.parts()[0].position, Some(7.into()));
    assert_eq!(sim.keys("rows").len(), 7);
    let keys = keys.lock().unwrap();
    assert!(!keys.is_empty() && keys.iter().all(|key| key == "kim@example.org"));
}

/// Something else than JSON is a text then, and a panic ends nothing.
#[tokio::test(start_paused = true)]
async fn r31_whatever_the_function_for_the_data_does_the_run_goes_on() {
    const NOT_SHOWN: &str = "it cannot be shown, because the function for it has panicked";
    type Mask = fn(&str) -> String;
    let masks: [(Mask, &str); 2] = [
        (|_| "a secret place".into(), "a secret place"),
        (|_| panic!("a bug in the mask"), NOT_SHOWN),
    ];
    for (mask, shown) in masks {
        let (events, sim) = (Events::new(), Sim::new(1));
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let load = cx.step("load").read(p.numbers(1..=7)).chunks(3);
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    insert_all(tx, "rows", items).await?;
                    p.point("written").await
                };
                Ok(load.write(write).await.map(drop)?)
            };
            p.job(Job::new("job", "1").mask_data(mask), work).await
        };
        let a = sim.process("a").on("written", 2, Fault::DieBefore);
        assert!(a.start(program).await.died());
        sim.process("b").start(program).await.completed();
        assert_eq!(sim.keys("rows").len(), 7);
        let span = format!("SPAN job job=job key={shown}");
        assert_eq!(events.with("SPAN job"), [span.clone(), span]);
        let taken = events.with("goes on with a part");
        assert!(
            taken[0].ends_with(&format!("position=\"{shown}\"")),
            "{taken:?}"
        );
    }
}

/// A program prints the error of its start, and often the same people see that as the log. So the error has the text for them as well. But
/// the program itself can still look at all of it.
#[tokio::test(start_paused = true)]
async fn r31_a_program_can_print_its_error_as_others_may_see_it() {
    const DATA: &str = "kim@example.org";
    let hide = |text: &str| text.replace(DATA, "***");
    let job = |key: &str, params: &str| Job::new("job", key).params(&params);
    let fails = async |cx: Cx<SimTx>| {
        let mails = cx.step("mails").run(async |_| Err::<(), _>(DATA.into()));
        Ok(mails.await?)
    };
    // What the parts have said is in the message, and not behind it.
    let some_parts = async |cx: Cx<SimTx>| {
        let parts = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |_: Part<SimTx>, n: i64| Err(format!("{n}: {DATA}").into());
        Ok(parts.each(1, each).await.map(drop)?)
    };
    for masks in [true, false] {
        let sim = Sim::new(1);
        let set = |job: Job| if masks { job.mask(hide) } else { job };
        let a = sim.process("a");
        let errors = [
            a.job(set(job("1", DATA)), fails).await.unwrap_err(),
            a.job(set(job("2", DATA)), some_parts).await.unwrap_err(),
            // It is refused, because the run was begun with other parameters.
            a.job(set(job("1", "other")), fails).await.unwrap_err(),
        ];
        for (error, start) in errors.iter().zip(sim.starts()) {
            let all = format!("{error:?}");
            assert!(all.contains(DATA), "{all}");
            let wants = if masks { hide(&all) } else { all };
            assert_eq!(error.masked(), wants);
            assert_eq!(start.failure, Some(wants), "the table has the same");
        }
    }
    // It is the same if the function for the text panics, or if nothing has begun yet.
    let broken = Job::new("job", "").mask(|_| panic!("a bug in the mask"));
    let error = Sim::new(1).process("a").job(broken, fails).await;
    let hidden = "it cannot be shown, because the function for it has panicked";
    assert_eq!(error.unwrap_err().masked(), hidden);
}

/// What the job inside hides is not hidden by the one around it, unless that one does so as well. But its own words are never missing.
#[tokio::test(start_paused = true)]
async fn r31_the_error_of_a_job_around_another_one_is_masked_by_its_own_function() {
    let sim = Sim::new(1);
    let p = sim.process("a");
    for (masks, text) in [
        (
            false,
            "step `all` failed: step `mails` failed: a secret address",
        ),
        (
            true,
            "step `all` failed: step `mails` failed: a *** address",
        ),
    ] {
        let inner = async |_: bool| {
            let job = Job::new("inner", masks).mask(|_| "hidden".into());
            let fails = async |cx: Cx<SimTx>| {
                let mails = cx.step("mails");
                let mails = mails.run(async |_| Err::<(), _>("a secret address".into()));
                Ok(mails.await?)
            };
            Ok(p.job(job, fails).await.map(drop)?)
        };
        let outer = Job::new("outer", masks);
        let outer = match masks {
            true => outer.mask(|text| text.replace("secret", "***")),
            false => outer,
        };
        let work = async |cx: Cx<SimTx>| Ok(cx.step("all").run(inner).await?);
        let error = p.job(outer, work).await.unwrap_err();
        assert_eq!(error.masked(), text);
    }
}

/// The key that cannot be one is not shown either.
#[tokio::test(start_paused = true)]
async fn r31_a_key_that_is_refused_is_not_shown() {
    let sim = Sim::new(1);
    let job = Job::new("job", "kim\n").mask_data(|key| key.replace("kim", "***"));
    let a = sim.process("a");
    let end = a.start(async |p| p.job(job, async |_| Ok(())).await);
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse);
    assert!(
        error.to_string().ends_with(r#"characters: "***\n""#),
        "{error}"
    );
    let _ = passing(error);
}
