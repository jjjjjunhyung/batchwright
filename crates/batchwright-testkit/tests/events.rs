//! What a start says while it works: R32 of docs/rules.md.

use batchwright::store::{Cause, Store};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Report, Result, passing};
use batchwright_testkit::events::Events;
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// Writes 1 to 7 in chunks of 3. The service that is asked about 5 is busy so many times, and does not like 6.
async fn import(p: Process, busy: &Cell<i32>) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let items = items.max_rejects(1).map(async |n| match n {
            5 if busy.replace(busy.get() - 1) > 0 => Err(passing("the service is busy")),
            6 => Err("6 is secret")?,
            n => Ok(n),
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            for n in items {
                tx.insert("orders", *n, "").await?;
            }
            Ok(())
        };
        items.write(write).await?;
        Ok(())
    };
    let job = Job::new("import", "2026-12-31").mask(|text| text.replace("secret", "***"));
    p.job(job, work).await
}

/// Everything that happened to a run can be read: when it began and ended, what each step did, which items were set aside and why,
/// and that it goes on after another process has died.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_what_it_does() {
    let events = Events::new();
    let sim = Sim::new(1);
    let busy = Cell::new(0);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(async |p| import(p, &busy).await).await.died());
    let b = sim.process("b");
    b.start(async |p| import(p, &busy).await).await.completed();

    assert_eq!(
        events.with("SPAN job"),
        ["SPAN job name=import key=2026-12-31"; 2]
    );
    assert_eq!(events.with("the start begins").len(), 2);
    let waits = events.with("waits for another process");
    assert_eq!(
        waits,
        [
            "INFO waits for another process. If that is dead, this takes 30s, or longer if it was not the first one step=load"
        ]
    );
    let taken = events.with("goes on with a part");
    assert_eq!(
        taken,
        ["INFO goes on with a part that was begun before step=load part=0 position=3"]
    );
    let aside = events.with("set aside");
    assert_eq!(
        aside,
        ["WARN an item is set aside position=6 kind=work reason=6 is ***"]
    );
    let done = events.with("the step is done");
    assert_eq!(done.len(), 1, "{done:?}");
    assert!(
        done[0].contains("step=load read=7 written=6 rejected=1"),
        "{done:?}"
    );
    assert_eq!(events.with("the run is completed").len(), 1);
    assert!(events.with("secret").is_empty());
}

/// Whoever watches the job hears why nothing happens, but not of errors that pass at once.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_why_it_waits() {
    for (times, warned) in [(2, false), (5, true)] {
        let events = Events::new();
        let sim = Sim::new(1);
        let busy = Cell::new(times);
        let a = sim.process("a");
        a.start(async |p| import(p, &busy).await).await.completed();
        let tries = events.with("tries again");
        assert_eq!(tries.len() as i32, times, "{tries:?}");
        assert!(tries[0].starts_with("DEBUG"), "{tries:?}");
        assert!(
            tries[0].contains("the item at 5 failed: the service is busy"),
            "{tries:?}"
        );
        let warnings = tries.iter().filter(|line| line.starts_with("WARN"));
        assert_eq!(warnings.count() > 0, warned, "{tries:?}");
    }

    let events = Events::new();
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 1, Fault::Outage(20));
    a.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    let away = events.with("the database cannot be reached");
    assert!(
        away.iter().any(|line| line.starts_with("WARN tries again")),
        "{away:?}"
    );
}

/// The first part has the only connection.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_it_waits_for_a_connection() {
    let events = Events::new();
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("load").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, n: i64| {
            let work = async |tx: &mut SimTx| {
                sleep(Duration::from_secs(5)).await;
                tx.insert("rows", n, "").await
            };
            Ok(part.tx(work).await?)
        };
        Ok(parts.each(2, each).await?)
    };
    let a = sim.process("a");
    let job = async |p: Process| p.job(Job::new("job", "1"), work).await;
    a.start(job).await.completed();
    let waits = events.with("waits for a connection");
    assert_eq!(waits.len(), 1, "{waits:?}");
    assert!(waits[0].starts_with("DEBUG"), "{waits:?}");
    assert!(waits[0].contains("step=load part=1"), "{waits:?}");
}

/// Two processes have died before they saved anything, so it may be the part that kills them.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_a_part_may_kill_its_processes() {
    let events = Events::new();
    let sim = Sim::new(1);
    for name in ["a", "b"] {
        let p = sim.process(name).on("commit", 1, Fault::DieBefore);
        assert!(
            p.start(async |p| import(p, &Cell::new(0)).await)
                .await
                .died()
        );
    }
    let c = sim.process("c");
    c.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    let taken = events.with("vanish before they save anything");
    assert!(
        !taken.is_empty() && taken.iter().all(|line| line.starts_with("WARN")),
        "{taken:?}"
    );
    assert!(taken[0].contains("step=load part=0 lease="), "{taken:?}");
}

#[tokio::test(start_paused = true)]
async fn r32_a_start_says_how_it_ended() {
    let sim = Sim::new(1);
    let events = Events::new();
    let a = sim
        .process("a")
        .on("commit", 1, Fault::FailBefore(Cause::Other));
    a.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .error();
    let failed = events.with("the start has failed");
    assert!(
        failed.len() == 1 && failed[0].contains("the call failed"),
        "{failed:?}"
    );

    let b = sim.process("b").on("begin", 1, Fault::Stop);
    b.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .error();
    assert_eq!(events.with("the start was stopped").len(), 1);

    let c = sim.process("c");
    c.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    let d = sim.process("d");
    d.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    assert_eq!(events.with("the run was completed before").len(), 1);
}

/// Three parts at the same time in the only process there is, and one of them takes a minute. The workers that have nothing left to
/// do wait for it, and not for another process.
#[tokio::test(start_paused = true)]
async fn r32_a_start_does_not_wait_for_another_process_if_there_is_none() {
    let events = Events::new();
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("files").parts(async || Ok(vec![1, 60, 1]));
        let each = async |part: Part<SimTx>, secs: u64| {
            let work = async |_| {
                sleep(Duration::from_secs(secs)).await;
                Ok(())
            };
            Ok(part.run(work).await?)
        };
        Ok(parts.each(3, each).await?)
    };
    let a = sim.process("a");
    let job = async |p: Process| p.job(Job::new("import", "1"), work).await;
    a.start(job).await.completed();
    let waits = events.with("waits for another process");
    assert!(waits.is_empty(), "{waits:?}");
}

/// All workers of the second process wait for the first one, which works for a minute. It says so once, and also that this can take
/// longer than a lease.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_once_that_it_waits_for_another_process() {
    let events = Events::new();
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
        let each = async |part: Part<SimTx>, _: i64| {
            let work = async |_| {
                sleep(Duration::from_secs(60)).await;
                Ok(())
            };
            Ok(part.run(work).await?)
        };
        Ok(parts.each(3, each).await?)
    };
    let job = async |p: Process| p.job(Job::new("import", "1"), work).await;
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(5)).await;
        b.start(job).await
    };
    let (first, second) = tokio::join!(a.start(job), later);
    first.completed();
    second.completed();
    let waits = events.with("waits for another process");
    assert_eq!(waits.len(), 1, "{waits:?}");
    assert!(waits[0].contains("30s, or longer"), "{waits:?}");
}

/// A start that is refused is written into the tables as a failed one. Whoever only has the log has to hear of it as well: other
/// parameters, a run that was given up, and a start that wants to be alone beside another one.
#[tokio::test(start_paused = true)]
async fn r32_a_start_that_is_refused_says_how_it_ended() {
    let sim = Sim::new(1);
    let start = async |job: Job| {
        let events = Events::new();
        let work = async |cx: Cx<SimTx>| {
            let slow = async |_| {
                sleep(Duration::from_secs(60)).await;
                Err::<(), _>("no".into())
            };
            Ok(cx.step("slow").run(slow).await?)
        };
        let p = sim.process("a");
        let error = p.start(async |p| p.job(job, work).await).await.error();
        (error.kind(), events.with("the start has failed").len())
    };
    let job = || Job::new("import", "1").params(&1);
    let mut said = vec![start(job()).await];
    said.push(start(job().params(&2)).await);
    let later = async {
        sleep(Duration::from_secs(5)).await;
        start(job().alone()).await
    };
    let (_, alone) = tokio::join!(start(job()), later);
    said.push(alone);
    sim.abandon("import", "1").await.unwrap();
    said.push(start(job()).await);
    let kinds = [
        ErrorKind::Function,
        ErrorKind::Changed,
        ErrorKind::Running,
        ErrorKind::Abandoned,
    ];
    assert_eq!(said, kinds.map(|kind| (kind, 1)));
}

/// One part has failed when the start is asked to stop. The error of the start and its row show it (R29), and the log has to as well.
#[tokio::test(start_paused = true)]
async fn r32_a_start_that_was_stopped_says_what_went_wrong_beside_it() {
    let events = Events::new();
    let sim = Sim::new(1);
    let work = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("files").parts(async || Ok(vec![0, 1]));
            let each = async |part: Part<SimTx>, n: i32| {
                if n == 0 {
                    return Err("the file 0 is broken".into());
                }
                let write = async |_: &mut SimTx, _: &[i64]| p.point("written").await;
                let numbers = part.read(p.numbers(1..=9)).chunks(1);
                Ok(numbers.write(write).await.map(drop)?)
            };
            Ok(parts.each(2, each).await?)
        };
        p.job(Job::new("import", "1"), work).await
    };
    let p = sim.process("a").on("written", 2, Fault::Stop);
    let error = p.start(work).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped);
    let ended = events.with("the start was stopped");
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert!(ended[0].starts_with("WARN"), "{ended:?}");
    assert!(ended[0].contains("the file 0 is broken"), "{ended:?}");
}

/// Hears what a program hears that only logs warnings. A span or an event of a lower level is not there for it.
#[derive(Default, Clone)]
struct OnlyWarnings(Arc<Mutex<Vec<String>>>);

impl Subscriber for OnlyWarnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }
    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let mut lines = self.0.lock().unwrap();
        lines.push(format!("SPAN {}", span.metadata().name()));
        Id::from_u64(lines.len() as u64)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        self.0.lock().unwrap().push(format!("{event:?}"));
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Only the spans say which job a warning is about, and in which step an item was set aside.
#[tokio::test(start_paused = true)]
async fn r32_a_warning_says_which_job_it_is_about() {
    let heard = OnlyWarnings::default();
    let _guard = tracing::subscriber::set_default(heard.clone());
    let sim = Sim::new(1);
    let a = sim.process("a");
    a.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    let lines = heard.0.lock().unwrap().clone();
    let has = |text: &str| lines.iter().any(|line| line.contains(text));
    assert!(has("an item is set aside"), "{lines:?}");
    assert!(has("SPAN job") && has("SPAN part"), "{lines:#?}");
}

/// Another process still works on the step under its old name, for almost an hour (R8).
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_it_waits_for_another_step() {
    let events = Events::new();
    let sim = Sim::new(1);
    let one_step = async |p: Process, name: &str| {
        let slow = async |_| {
            sleep(Duration::from_secs(3000)).await;
            Ok(())
        };
        let work = async |cx: Cx<SimTx>| Ok(cx.step(name).run(slow).await?);
        p.job(Job::new("import", "1"), work).await
    };
    let (old, new) = (sim.process("old"), sim.process("new"));
    let later = async {
        sleep(Duration::from_secs(5)).await;
        new.start(async |p| one_step(p, "load2").await).await
    };
    let _ = tokio::join!(old.start(async |p| one_step(p, "load").await), later);
    let waits = events.with("waits, because the run has begun another step");
    assert_eq!(waits.len(), 1, "{waits:?}");
    let says = "step=load2 other=load is_worked_on=true";
    assert!(waits[0].contains(says), "{waits:?}");
}

/// Of the items that are busy for a moment nobody has to hear. Only once the same thing fails for a second, somebody may want to look.
#[tokio::test(start_paused = true)]
async fn r32_a_try_is_worth_a_warning_once_the_same_thing_fails_for_a_second() {
    for (times, warned) in [(1, false), (2, false), (3, true)] {
        let (events, sim) = (Events::new(), Sim::new(1));
        let calls = RefCell::new(BTreeMap::<i64, u32>::new());
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("load").read(records(1..=2000));
            let items = items.chunks(100).at_once(10);
            let items = items.map(async |n| {
                let mut calls = calls.borrow_mut();
                let call = calls.entry(n).and_modify(|n| *n += 1).or_insert(1);
                match n % 50 == 0 && *call <= times {
                    true => Err(passing("busy")),
                    false => Ok(n),
                }
            });
            items.write(async |_, _| Ok(())).await?;
            Ok(())
        };
        let job = async |p: Process| p.job(Job::new("import", "1"), work).await;
        sim.process("a").start(job).await.completed();
        let tries = events.with("tries again");
        // In each chunk the items that are busy wait together.
        assert_eq!(tries.len() as u32, 20 * times, "{tries:?}");
        let warnings: Vec<_> = tries.iter().filter(|l| l.starts_with("WARN")).collect();
        assert_eq!(!warnings.is_empty(), warned, "{warnings:?}");
        if let Some(warning) = warnings.first() {
            assert!(warning.contains("the item at 50 failed: busy"), "{warning}");
            let number = |name| {
                let value = warning.split(name).nth(1)?;
                value.split(' ').next()?.parse::<u64>().ok()
            };
            // 0.2 and 0.8 seconds have gone by, and the next one is 3.2 seconds long.
            assert!(
                (1000..1300).contains(&number("after_ms=").unwrap()),
                "{warning}"
            );
            assert!(
                (3200..=4000).contains(&number("pause_ms=").unwrap()),
                "{warning}"
            );
        }
    }
}
