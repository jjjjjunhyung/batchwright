//! What a start says while it works: R32 of docs/rules.md.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::store::{Cause, Fut, Store};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Report, Result, csv, list, passing};
use batchwright_testkit::around::{Around, Hook, Silence};
use batchwright_testkit::events::Events;
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};
use tracing_core::span::Current;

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
        ["SPAN job job=import key=2026-12-31"; 2]
    );
    assert_eq!(events.with("the start begins").len(), 2);
    let waits = events.with("waits for another process");
    assert_eq!(
        waits,
        [
            "INFO waits for another process. If that is dead, this takes 30s, or longer if it was not the first one step=load lease_ms=30000"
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

/// There is one connection, and several parts work at the same time. That each of them waits for a moment is said on the lowest level only.
/// Once the parts of a step have waited for 5 seconds in all, somebody hears why it takes so long, and what to do about it.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_it_waits_for_a_connection() {
    // How long the function works with each chunk of a part, how many chunks the two parts have, and when somebody hears of it.
    for (seconds, chunks, heard_after) in [(1, 2, None), (1, 20, Some(4..9)), (60, 2, Some(5..6))] {
        let (events, sim) = (Events::new(), Sim::new(1));
        sim.set_rooms(1);
        let job = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let parts = cx.step("load").parts(async || Ok(vec![0, 1]));
                let each = async |part: Part<SimTx>, _: i64| {
                    let numbers = part.read(p.numbers(1..=chunks)).chunks(1);
                    let write = async |_: &mut SimTx, _: &[i64]| {
                        sleep(Duration::from_secs(seconds)).await;
                        Ok(())
                    };
                    numbers.write(write).await?;
                    Ok(())
                };
                parts.each(2, each).await?;
                Ok(())
            };
            // So that no function is cut off because its transaction is silent.
            let job = Job::new("job", "1").lease(Duration::from_secs(600));
            p.job(job, work).await
        };
        sim.process("a").start(job).await.completed();
        let waits = events.with("DEBUG waits for a connection, because other functions");
        assert!(waits[0].ends_with("step=load part=1"), "{waits:?}");
        let waits = "INFO waits for a connection, because other functions work with all of them. `max_transactions` of the store lets \
                     more of them do that, in MongoDB `maxPoolSize` in the address step=load part=";
        let when = events.when(waits);
        let Some(heard_after) = heard_after else {
            assert!(when.is_empty(), "{when:?}");
            continue;
        };
        assert!(
            when.len() == 1 && heard_after.contains(&(when[0] / 1000)),
            "{when:?}"
        );
    }
}

/// There can be thousands of parts with steps of their own, and it is the same reason for all of them. Another step at the top says it again.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_once_for_each_step_that_it_waits_for_a_connection() {
    let (events, sim) = (Events::new(), Sim::new(1));
    sim.set_rooms(1);
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let slow = async |_: &mut SimTx| {
                sleep(Duration::from_secs(20)).await;
                Ok(())
            };
            let parts = cx.step("files").parts(async || Ok(vec![0, 1, 2]));
            let each = async |part: Part<SimTx>, _: i64| {
                part.step("load").tx(slow).await?;
                part.step("sum").tx(slow).await?;
                Ok(())
            };
            parts.each(3, each).await?;
            let parts = cx.step("mails").parts(async || Ok(vec![0, 1, 2]));
            parts
                .each(3, async |part: Part<SimTx>, _: i64| {
                    Ok(part.tx(slow).await?)
                })
                .await?;
            // The only one, so it does not wait.
            cx.step("last").tx(slow).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(job).await.completed();
    let waits = events.with("INFO waits for a connection");
    let [files, mails] = &waits[..] else {
        panic!("{waits:?}");
    };
    assert!(files.contains("step=files["), "{files}");
    assert!(mails.contains("step=mails part="), "{mails}");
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
    assert!(
        taken[0].contains("step=load part=0 lease_ms=60000"),
        "{taken:?}"
    );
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

/// Alarms go by these lines. So their words, their levels and their fields stay in all versions 1.x (docs/stability.md).
#[tokio::test(start_paused = true)]
async fn r32_the_lines_about_the_end_of_a_start_stay() {
    let (store, events) = (Memory::new(), Events::new());
    let job = || Job::new("import", "1");
    // After the wish to stop no step begins.
    let step = async |cx: Cx<MemoryTx>| {
        sleep(Duration::from_secs(1)).await;
        Ok(cx.step("load").run(async |_| Ok(())).await?)
    };
    let stopped = job().stop_on(async {}).run(&store, step).await;
    stopped.expect_err("it was asked to stop");
    let fails = async |_: Cx<MemoryTx>| Err::<(), _>("there is no file".into());
    let failed = job().run(&store, fails).await;
    failed.expect_err("something is wrong");
    for already_completed in [false, true] {
        let report = job().run(&store, step).await.expect("nothing is wrong");
        assert_eq!(report.already_completed, already_completed);
    }
    for line in [
        "INFO the start was stopped run=.. start=.. elapsed_ms=..",
        "WARN the start has failed run=.. start=.. elapsed_ms=.. error=`import` failed: there is no file",
        "INFO the run is completed run=.. start=.. elapsed_ms=..",
        "INFO the run was completed before run=.. start=.. elapsed_ms=..",
    ] {
        let words = line
            .split_once(' ')
            .and_then(|(_, rest)| rest.split_once(" run="));
        let said = events.with(words.expect("it has both").0);
        // The numbers are others each time.
        let said = said.iter().map(|said| {
            let words = said.split(' ').map(|word| match word.split_once('=') {
                Some((name, number)) if number.parse::<i64>().is_ok() => format!("{name}=.."),
                _ => word.into(),
            });
            words.collect::<Vec<_>>().join(" ")
        });
        assert_eq!(said.collect::<Vec<_>>(), [line]);
    }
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

/// Knows which span the thread is in, as whoever sends spans away does, and how often each of them is held.
#[derive(Default)]
struct Spans(
    Mutex<Vec<(&'static Metadata<'static>, usize)>>,
    Mutex<Vec<u64>>,
);

impl Spans {
    /// How many spans of this name there were, and how many of these are still open.
    fn count(&self, name: &str) -> (usize, usize) {
        let all = self.0.lock().unwrap();
        let of_it = all.iter().filter(|(about, _)| about.name() == name);
        let open = of_it.clone().filter(|(_, held)| *held > 0);
        (of_it.count(), open.count())
    }

    fn hold(&self, id: &Id, change: impl FnOnce(&mut usize)) -> usize {
        let held = &mut self.0.lock().unwrap()[id.into_u64() as usize - 1].1;
        change(held);
        *held
    }
}

impl Subscriber for Spans {
    fn enabled(&self, about: &Metadata<'_>) -> bool {
        about.is_span()
    }
    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let mut all = self.0.lock().unwrap();
        all.push((span.metadata(), 1));
        Id::from_u64(all.len() as u64)
    }
    fn clone_span(&self, id: &Id) -> Id {
        self.hold(id, |held| *held += 1);
        id.clone()
    }
    fn try_close(&self, id: Id) -> bool {
        self.hold(&id, |held| *held -= 1) == 0
    }
    fn current_span(&self) -> Current {
        match self.1.lock().unwrap().last() {
            Some(id) => Current::new(
                Id::from_u64(*id),
                self.0.lock().unwrap()[*id as usize - 1].0,
            ),
            None => Current::none(),
        }
    }
    fn enter(&self, id: &Id) {
        self.1.lock().unwrap().push(id.into_u64());
    }
    fn exit(&self, _: &Id) {
        self.1.lock().unwrap().pop();
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
}

/// Hears everything, and notes which module it comes from and with which target.
#[derive(Default, Clone)]
struct Targets(Arc<Mutex<BTreeMap<String, BTreeSet<String>>>>);

impl Subscriber for Targets {
    fn enabled(&self, about: &Metadata<'_>) -> bool {
        let module = about.module_path().unwrap_or_default().to_owned();
        let mut all = self.0.lock().unwrap();
        all.entry(module).or_default().insert(about.target().into());
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// A filter goes by the target. So it is the same one for everything, wherever that comes from: a step, the source, or one of the tasks beside
/// the start. The test in `log.rs` looks at what no job meets here.
#[tokio::test(start_paused = true)]
async fn r32_every_event_and_every_span_has_the_same_target() {
    #[derive(serde::Deserialize)]
    struct Order {
        id: i64,
    }
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("events-targets.csv");
    // One column too many, and a bad row.
    std::fs::write(&path, "id,color\n1,red\nx,blue\n3,red\n").unwrap();
    let heard = Targets::default();
    let _guard = tracing::subscriber::set_default(heard.clone());
    let sim = Sim::new(1);
    let a = sim
        .process("a")
        .on("beat", 3, Fault::FailBefore(Cause::Passing));
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let orders = cx.step("load").read(csv::<Order>(&path)).max_rejects(1);
            let orders = orders.map(async |order| {
                sleep(Duration::from_secs(20)).await;
                Ok(order.id)
            });
            orders.write(async |_, _| Ok(())).await?;
            Ok(())
        };
        p.job(Job::new("import", "1"), work).await
    };
    a.start(job).await.completed();
    let heard = heard.0.lock().unwrap();
    let ours = heard
        .iter()
        .filter(|(module, _)| *module == "batchwright" || module.starts_with("batchwright::"));
    let ours = Vec::from_iter(ours);
    for module in [
        "chunk::flow",
        "files::csv",
        "held",
        "job",
        "progress",
        "shared",
        "step",
    ] {
        let module = format!("batchwright::{module}");
        assert!(ours.iter().any(|(its, _)| **its == module), "{ours:?}");
    }
    for (module, targets) in &ours {
        assert!(targets.iter().eq(["batchwright"]), "{module}: {targets:?}");
    }
}

/// A program that sends its spans away when they are closed can end right after the job.
#[tokio::test]
async fn r32_the_span_of_a_start_is_closed_when_run_comes_back() {
    let spans = Arc::new(Spans::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&spans));
    let store = Memory::new();
    for (key, fails) in [("good", false), ("bad", true), ("good", false)] {
        let job = Job::new("import", key).stop_on(std::future::pending());
        let work = async |cx: Cx<MemoryTx>| {
            let work = async |_: &mut MemoryTx| if fails { Err("no".into()) } else { Ok(()) };
            Ok(cx.step("load").tx(work).await?)
        };
        assert_eq!(job.run(&store, work).await.is_err(), fails);
        assert_eq!(spans.count("job").1, 0, "{key}");
    }
    assert_eq!(spans.count("job").0, 3);
}

/// The function of a part has a span, and the work that it does there is about the same part. In a task of its own that one has no span
/// around it, and needs another one.
#[tokio::test]
async fn r32_a_part_has_one_span() {
    let spans = Arc::new(Spans::default());
    let _guard = tracing::subscriber::set_default(Arc::clone(&spans));
    for (in_a_task, expected) in [(false, 3), (true, 6)] {
        let before = spans.count("part").0;
        let work = async |cx: Cx<MemoryTx>| {
            let parts = cx.step("load").parts(async || Ok(vec![1_i64, 2, 3]));
            let each = async |part: Part<MemoryTx>, n: i64| {
                let work = async move {
                    part.read(list("numbers", vec![n]))
                        .write(async |_, _| Ok(()))
                        .await
                };
                match in_a_task {
                    true => tokio::task::spawn_local(work).await??,
                    false => work.await?,
                };
                Ok(())
            };
            Ok(parts.each(2, each).await?)
        };
        let job = Job::new("import", in_a_task);
        let run = async { job.run(&Memory::new(), work).await };
        let _ = tokio::task::LocalSet::new().run_until(run).await.unwrap();
        assert_eq!(spans.count("part").0 - before, expected);
    }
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

/// Whoever writes the log as JSON gets numbers to add up and to compare, and no texts such as `1.2s`.
#[tokio::test(start_paused = true)]
async fn r32_a_time_is_a_number_of_milliseconds() {
    /// The name of a field, and its value if that is a number.
    type Heard = (String, Option<u64>);
    #[derive(Default, Clone)]
    struct Numbers(Arc<Mutex<Vec<Heard>>>);
    impl Visit for Numbers {
        fn record_u64(&mut self, field: &Field, value: u64) {
            let name = field.name().to_owned();
            self.0.lock().unwrap().push((name, Some(value)));
        }
        fn record_debug(&mut self, field: &Field, _: &dyn Debug) {
            self.0.lock().unwrap().push((field.name().into(), None));
        }
    }
    impl Subscriber for Numbers {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            event.record(&mut self.clone());
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }
    let heard = Numbers::default();
    let _guard = tracing::subscriber::set_default(heard.clone());
    let sim = Sim::new(1);
    let works = async |p: Process| {
        let slow = async |_| {
            sleep(Duration::from_secs(40)).await;
            Ok(())
        };
        let work = async |cx: Cx<SimTx>| Ok(cx.step("slow").run(slow).await?);
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(works).await.completed();
    let heard = heard.0.lock().unwrap();
    let times = heard.iter().filter(|(name, _)| name.ends_with("_ms"));
    let times = Vec::from_iter(times.map(|(_, time)| time.expect("a number")));
    // The line about the work after 30 seconds, the end of the step and the end of the start.
    let [at_work, step, start] = times[..] else {
        panic!("{times:?}")
    };
    assert_eq!(at_work, 30_000);
    assert!((40_000..41_000).contains(&step), "{step}");
    assert!((step..41_000).contains(&start), "{start}");
    let names = heard.iter().filter(|(_, time)| time.is_none());
    for (name, _) in names {
        assert!(!["elapsed", "after", "lease"].contains(&&**name), "{name}");
    }
}

/// What a start hears nothing of is said while it still waits, for each call once, and long before the call is given up.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_the_database_does_not_answer() {
    let calls = [
        ("take", 1, "take a part"),
        ("split", 1, "split a step"),
        ("begin", 2, "begin a transaction"),
        ("commit", 2, "commit a transaction"),
        ("check", 1, "check a transaction"),
        ("rollback", 1, "undo a transaction"),
        ("beat", 2, "renew the leases"),
        ("finish", 1, "note the end of the start"),
    ];
    for (point, nth, what) in calls {
        let (events, sim) = (Events::new(), Sim::new(1));
        let a = sim.process("a").on(point, nth, Fault::HangBefore);
        let once = Cell::new(true);
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("load").read(a.numbers(1..=7)).chunks(3);
            let write = async |_: &mut SimTx, items: &[i64]| {
                if items.contains(&7) {
                    sleep(Duration::from_secs(20)).await;
                }
                match items.contains(&4) && once.replace(false) {
                    true => Err(passing("busy")),
                    false => Ok(()),
                }
            };
            items.write(write).await?;
            Ok(())
        };
        let end = a.start(async |p| p.job(Job::new("job", 1), work).await);
        end.await.completed();
        let silent = events.with("the database does not answer");
        let line = format!("WARN the database does not answer what={what} after_ms=5000");
        assert_eq!(silent, [line], "{point}");
    }
}

/// The function has nothing to do with the database, and with the second lease the heartbeat comes every 200 seconds. Whenever it goes away,
/// somebody hears of it within 10 seconds, and also that it is back.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_within_ten_seconds_that_the_database_is_away() {
    for lease in [30, 600] {
        for away_after in (20_000..30_000).step_by(700) {
            let (events, sim) = (Events::new(), Sim::new(1));
            let store = Around::new(sim.process("a"), Silence::default());
            let work = async |cx: Cx<SimTx>| {
                let slow = async |_| {
                    sleep(Duration::from_secs(100)).await;
                    Ok(())
                };
                Ok(cx.step("slow").run(slow).await?)
            };
            let away = async {
                sleep(Duration::from_millis(away_after)).await;
                store.hook.begin();
                sleep(Duration::from_secs(30)).await;
                store.hook.end();
            };
            let job = Job::new("job", 1).lease(Duration::from_secs(lease));
            let (ended, ()) = tokio::join!(job.run(&store, work), away);
            assert!(ended.is_ok(), "it is back: {ended:?}");
            let said = events.when("WARN the database does not answer");
            let after = said[0] - away_after;
            assert!(after < 10_000, "{lease}: {after} ms after {away_after} ms");
            // One of these comes first, and the question for a sign of life only if it does.
            for what in ["ask for a sign of life", "renew the leases"] {
                let line = format!("the database does not answer what={what}");
                let said = events.with(&line);
                assert!(said.len() <= 1, "{said:?}");
            }
            let back = events.when("INFO the database answers again after_ms=");
            let after = back[0] - away_after - 30_000;
            assert!(back.len() == 1 && after < 12_000, "{after} ms");
        }
    }
}

/// The function is done, and its save waits for an answer for 100 seconds. Each call says so once, and the heartbeat, which is tried again all
/// the time, once in all. Nobody has to hear the same of the question for a sign of life.
#[tokio::test(start_paused = true)]
async fn r32_a_start_does_not_say_again_and_again_that_the_database_is_away() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let store = Around::new(sim.process("a"), Silence::default());
    let work = async |cx: Cx<SimTx>| {
        let one = async |tx: &mut SimTx| {
            sleep(Duration::from_secs(5)).await;
            tx.insert("rows", 1, "").await
        };
        Ok(cx.step("one").tx(one).await?)
    };
    let away = async {
        // A moment after it has given a sign of life.
        sleep(Duration::from_millis(4500)).await;
        store.hook.begin();
        sleep(Duration::from_secs(100)).await;
        store.hook.end();
    };
    let (ended, ()) = tokio::join!(Job::new("job", 1).run(&store, work), away);
    assert!(ended.is_ok(), "it is back: {ended:?}");
    let said = events.with("WARN the database does not answer");
    let calls = BTreeSet::from_iter(&said);
    assert_eq!(calls.len(), 2, "{said:?}");
    let count = |what| said.iter().filter(|line| line.contains(what)).count();
    // A call is given up after 30 seconds, and then the next one is made.
    assert_eq!(count("commit a transaction"), 1, "{said:?}");
    assert_eq!(count("renew the leases"), 1, "{said:?}");
    assert_eq!(events.with("the leases cannot be renewed").len(), 1);
    assert_eq!(events.with("the leases are renewed again").len(), 1);
    assert_eq!(events.with("the database answers again").len(), 1);
}

/// Every call goes to the database and back five times.
#[derive(Debug, Clone)]
struct RoundTrips;

impl Hook for RoundTrips {
    fn call<'a, T: Send + 'a>(&'a self, _: &'static str, call: Fut<'a, T>) -> Fut<'a, T> {
        Box::pin(async move {
            for _ in 0..5 {
                sleep(Duration::from_millis(1)).await;
            }
            call.await
        })
    }
}

/// A function computes, and only lets go of the thread for a moment now and then. So the calls of the step beside it take 750 milliseconds,
/// which is half of the time that they have. But the database has answered at once each time.
#[tokio::test]
async fn r32_a_function_that_keeps_the_thread_is_not_taken_for_a_silent_database() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let store = Around::new(Memory::new(), RoundTrips);
    let work = async |cx: Cx<_>| {
        let computes = async |_| {
            for _ in 0..25 {
                std::thread::sleep(Duration::from_millis(150));
                tokio::task::yield_now().await;
            }
            Ok(())
        };
        let load = cx.step("load").read(sim.process("a").numbers(1..=100));
        let writes = load.chunks(1).write(async |_, _| Ok(()));
        let computes = cx.step("computes").run(computes);
        let (computed, written) = tokio::join!(computes, writes);
        written?;
        Ok(computed?)
    };
    let job = Job::new("job", 1).lease(Duration::from_secs(3));
    let ended = job.run(&store, work).await;
    assert!(ended.is_ok(), "nothing is wrong: {ended:?}");
    assert_eq!(events.with("the database does not answer"), [""; 0]);
}

/// With a short lease the calls have less time, and so has this.
#[tokio::test(start_paused = true)]
async fn r32_a_start_with_a_short_lease_says_earlier_that_nobody_answers() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let a = sim.process("a").on("commit", 1, Fault::HangBefore);
    let work = async |cx: Cx<SimTx>| Ok(cx.step("one").tx(async |_| Ok(())).await?);
    let job = Job::new("job", 1).lease(Duration::from_secs(4));
    a.start(async |p| p.job(job, work).await).await.completed();
    let silent = events.with("the database does not answer");
    assert_eq!(silent.len(), 1, "{silent:?}");
    assert!(silent[0].ends_with("after_ms=2000"), "{silent:?}");
}

/// A commit without an answer is still on its way. Whoever asks for it waits for that transaction, and the database is not to blame.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_it_waits_for_another_transaction() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let in_flight = Fault::InFlight {
        secs: 20,
        lands: true,
        error: true,
    };
    let a = sim.process("a").on("commit", 1, in_flight);
    a.start(async |p| import(p, &Cell::new(0)).await)
        .await
        .completed();
    let waits = events.with("waits for another transaction to end");
    let line = "WARN waits for another transaction to end what=find out what became of a commit after_ms=5000";
    assert_eq!(waits, [line]);
    assert_eq!(events.with("does not answer"), [""; 0]);
}

/// The same, and then the database goes away. Whoever reads that it waits for another transaction does not know that yet.
#[tokio::test(start_paused = true)]
async fn r32_a_start_that_waits_for_a_transaction_says_that_the_database_is_away() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let in_flight = Fault::InFlight {
        secs: 20,
        lands: true,
        error: true,
    };
    let a = sim.process("a").on("commit", 1, in_flight);
    let store = Around::new(a, Silence::default());
    let away = async {
        sleep(Duration::from_secs(1)).await;
        store.hook.begin();
        sleep(Duration::from_secs(20)).await;
        store.hook.end();
    };
    let work = async |cx: Cx<SimTx>| Ok(cx.step("one").tx(async |_| Ok(())).await?);
    let (ended, ()) = tokio::join!(Job::new("job", 1).run(&store, work), away);
    assert!(ended.is_ok(), "it is back: {ended:?}");
    let waits = events.when("waits for another transaction to end");
    let silent = events.when("the database does not answer what=ask for a sign of life");
    assert!(
        waits[0] < silent[0] && silent[0] < 11_000,
        "{waits:?}, {silent:?}"
    );
}

/// The heart stands still for a while. Others can take the start for dead after that, so whoever watches it has to know, but one line is
/// enough. A function that works for half an hour hears nothing of it.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_its_leases_are_not_renewed() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let a = (3..=7).fold(sim.process("a"), |a, nth| {
        a.on("beat", nth, Fault::FailBefore(Cause::Passing))
    });
    let work = async |cx: Cx<SimTx>| {
        let slow = async |_| {
            sleep(Duration::from_secs(1800)).await;
            Ok(())
        };
        Ok(cx.step("slow").run(slow).await?)
    };
    let job = async |p: Process| p.job(Job::new("job", 1), work).await;
    a.start(job).await.completed();
    let failed = events.with("the leases cannot be renewed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(failed[0].starts_with("WARN"), "{failed:?}");
    assert!(
        failed[0].ends_with("error=the call failed (Passing)"),
        "{failed:?}"
    );
    let again = events.with("the leases are renewed again");
    assert_eq!(again, ["INFO the leases are renewed again"]);
    // The first beat comes before the job begins. The third one is the second of these, and the fifth after that works again.
    let (failed, again) = (events.when("cannot be renewed"), events.when("again"));
    assert!((20_000..20_100).contains(&failed[0]), "{failed:?}");
    assert!((35_000..35_200).contains(&again[0]), "{again:?}");
}

/// Two of three files fail, and the last one takes an hour. Nobody has to wait for that to hear of the others.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_at_once_that_a_part_has_failed() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("files").parts(async || Ok(vec![1, 2, 3000]));
        let each = async |part: Part<SimTx>, secs: u64| {
            let inner = async |_| {
                sleep(Duration::from_secs(secs)).await;
                match secs {
                    3000 => Ok(()),
                    _ => Err(format!("the secret file {secs} is broken"))?,
                }
            };
            Ok(part.run(inner).await?)
        };
        Ok(parts.each(3, each).await.map(drop)?)
    };
    let job = Job::new("job", 1).mask(|text| text.replace("secret ", ""));
    let p = sim.process("a");
    let error = p.start(async |p| p.job(job, work).await).await.error();
    assert!(format!("{error:?}").contains("secret"), "{error:?}");
    let failed = events.with("a part has failed");
    let lines = [0, 1].map(|part| {
        let why = format!(
            "step `files`, part {part} failed: the file {} is broken",
            part + 1
        );
        format!("WARN a part has failed step=files part={part} error={why}")
    });
    assert_eq!(failed, lines);
    let when = events.when("a part has failed");
    assert!(when[0] < 1100 && when[1] < 2100, "{when:?}");
}

/// A part that somebody else has by now has not failed, and neither has one that was asked to stop.
#[tokio::test(start_paused = true)]
async fn r32_a_part_that_got_lost_or_was_stopped_has_not_failed() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let a = sim.process("a").on("commit", 2, Fault::FreezeBefore(50));
    let program = async |p: Process| import(p, &Cell::new(0)).await;
    let (b, c) = (sim.process("b"), sim.process("c"));
    let later = async {
        sleep(Duration::from_secs(1)).await;
        b.start(program).await
    };
    let (first, second) = tokio::join!(a.start(program), later);
    first.completed();
    second.completed();
    assert_eq!(events.with("another process has the part now").len(), 1);
    let stopped = c.on("begin", 1, Fault::Stop);
    let other = async |p: Process| {
        let load = async |cx: Cx<SimTx>| {
            let write = async |_: &mut SimTx, _: &[i64]| Ok(());
            let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            Ok(numbers.write(write).await.map(drop)?)
        };
        p.job(Job::new("other", "1"), load).await
    };
    assert_eq!(
        stopped.start(other).await.error().kind(),
        ErrorKind::Stopped
    );
    assert_eq!(events.with("a part has failed"), [""; 0]);
}

/// A step reads 10 numbers in a second, later 5, and the functions of two others take long without any numbers: one that has a part, and
/// one that finds out what the parts are.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_how_far_it_has_come() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let p = sim.process("a");
    let numbers = p.numbers(1..=560);
    let slow = async || {
        sleep(Duration::from_secs(45)).await;
        Ok(())
    };
    let work = async |cx: Cx<SimTx>| {
        let load = cx.step("load").read(numbers).chunks(10).max_rejects(100);
        let load = load.map(async |n| match n % 100 {
            0 => Err("bad".into()),
            _ => Ok(n),
        });
        let write = async |_: &mut SimTx, items: &[i64]| {
            let secs = if items[0] <= 300 { 1 } else { 2 };
            sleep(Duration::from_secs(secs)).await;
            Ok(())
        };
        load.write(write).await?;
        cx.step("slow").run(async |_| slow().await).await?;
        let split = async || {
            slow().await?;
            Ok(vec![1])
        };
        let each = async |part: Part<SimTx>, _: i32| {
            part.step("inner").run(async |_| Ok(())).await?;
            Ok(())
        };
        cx.step("files").parts(split).each(1, each).await?;
        Ok(())
    };
    let job = async |p: Process| p.job(Job::new("job", 1), work).await;
    p.start(job).await.completed();

    for (when, n) in events.when("INFO at work").into_iter().zip(1..) {
        let at = n * 30_000;
        assert!((at..at + 200).contains(&when), "{when} instead of {at}");
    }
    let lines = events.with("INFO at work");
    let lines = lines.iter().map(|line| {
        let fields = line.split(' ').skip(3);
        let fields = fields.map(|field| field.split_once('=').expect("a field"));
        BTreeMap::from_iter(fields)
    });
    let lines = Vec::from_iter(lines);
    let names = Vec::from_iter(lines.iter().map(|line| line["step"]));
    assert_eq!(names, ["load", "load", "slow", "slow", "files"]);
    let number = |line: usize, name: &str| lines[line][name].parse::<u64>().expect("a number");
    for (line, most, per_second) in [(0, 300, 10), (1, 450, 5)] {
        let read = number(line, "read");
        // A chunk can be on its way.
        assert!((most - 20..=most).contains(&read), "{lines:?}");
        assert_eq!(number(line, "rejected"), read / 100, "{lines:?}");
        assert_eq!(number(line, "written"), read - read / 100, "{lines:?}");
        let said = number(line, "per_second");
        assert!((per_second - 1..=per_second).contains(&said), "{lines:?}");
    }
    assert_eq!((number(2, "read"), number(2, "per_second")), (0, 0));

    let inner = "files[0] > inner";
    let begins = [
        "INFO a step begins step=load".to_owned(),
        "INFO a step begins step=slow".to_owned(),
        "INFO a step begins step=files".to_owned(),
        format!("DEBUG a step begins step={inner}"),
    ];
    assert_eq!(events.with("a step begins"), begins);
    // Before the function that splits it is called, which takes 45 seconds.
    let files = &events.when("a step begins step=files")[..2];
    assert!(files[1] - files[0] >= 45_000, "{files:?}");
    let done = events.with("the step is done");
    let load =
        "INFO the step is done step=load read=560 written=555 rejected=5 in_doubt=0 elapsed_ms=";
    assert!(done[0].starts_with(load), "{done:?}");
    let inner = format!("DEBUG the step is done step={inner}");
    assert!(done[2].starts_with(&inner), "{done:?}");
}

/// Another process does all the work. The one that waits for it says so, and not that it does anything.
#[tokio::test(start_paused = true)]
async fn r32_a_start_that_waits_is_not_at_work() {
    let sim = Sim::new(1);
    let job = async |p: Process| {
        let slow = async |_| {
            sleep(Duration::from_secs(100)).await;
            Ok(())
        };
        let work = async |cx: Cx<SimTx>| Ok(cx.step("slow").run(slow).await?);
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let works = async { a.start(job).await.completed() };
    let waits = async {
        sleep(Duration::from_secs(1)).await;
        b.start(job).await.completed();
    };
    let events = Events::new();
    tokio::join!(works, waits);
    assert_eq!(events.with("at work").len(), 3);
    assert_eq!(events.with("waits for another process").len(), 1);
    assert_eq!(events.with("a step begins").len(), 1);
    assert_eq!(events.with("the step is done").len(), 2);
}

/// A step that an earlier start has done is not done once more. Whoever adds up the numbers of the log must not count it twice.
#[tokio::test(start_paused = true)]
async fn r32_a_step_that_was_done_before_is_not_done_again() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let fails = Cell::new(true);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(p.numbers(1..=7));
            numbers.write(async |_, _| Ok(())).await?;
            match fails.replace(false) {
                true => Err("not today".into()),
                false => Ok(()),
            }
        };
        p.job(Job::new("job", 1), work).await
    };
    sim.process("a").start(program).await.error();
    sim.process("b").start(program).await.completed();
    assert_eq!(events.with("a step begins").len(), 1);
    assert_eq!(events.with("the step is done").len(), 1);
    let before = events.with("the step was done before");
    assert_eq!(before, ["DEBUG the step was done before step=load"]);
}

/// Something is saved every 8 minutes, then nothing for 25 minutes, and after that again nothing for 15. Each time one hears of it after 10
/// minutes, once, and only of the part that it is about and not of the one around it.
#[tokio::test(start_paused = true)]
async fn r32_a_start_says_that_nothing_was_saved_for_a_while() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let minutes = [8, 8, 25, 15, 1];
    let work = async |cx: Cx<SimTx>| {
        let parts = cx.step("files").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, _: i32| {
            let numbers = records(0..minutes.len() as i64);
            let load = part.step("load").read(numbers).chunks(1);
            let load = load.map(async |n| {
                sleep(Duration::from_secs(60 * minutes[n as usize])).await;
                Ok(n)
            });
            Ok(load.write(async |_, _| Ok(())).await.map(drop)?)
        };
        Ok(parts.each(1, each).await.map(drop)?)
    };
    let job = async |p: Process| p.job(Job::new("job", 1), work).await;
    sim.process("a").start(job).await.completed();
    let quiet = events.with("nothing was saved for a while");
    assert_eq!(quiet.len(), 2, "{quiet:?}");
    // 600.0 seconds.
    let begin = "WARN nothing was saved for a while step=files[0] > load part=0 after_ms=6000";
    let end = " stall_limit_ms=3600000";
    for line in quiet {
        assert!(line.starts_with(begin) && line.ends_with(end), "{line}");
    }
    let when = events.when("nothing was saved for a while");
    let minute = |n: u64| n * 60_000;
    for (when, at) in when.iter().zip([minute(16 + 10), minute(16 + 25 + 10)]) {
        assert!((at..at + 30_000).contains(when), "{when} instead of {at}");
    }
}

/// The time of a step can be far shorter than that of the job.
#[tokio::test(start_paused = true)]
async fn r32_the_while_goes_by_the_limit_of_the_step() {
    for (secs, is_long) in [(9, false), (11, true)] {
        let (events, sim) = (Events::new(), Sim::new(1));
        let work = async |cx: Cx<SimTx>| {
            sleep(Duration::from_secs(1)).await;
            let step = cx.step("quiet").stall_limit(Duration::from_secs(60));
            let quiet = async |_| {
                sleep(Duration::from_secs(secs)).await;
                Ok(())
            };
            Ok(step.run(quiet).await?)
        };
        let job = async |p: Process| p.job(Job::new("job", 1), work).await;
        sim.process("a").start(job).await.completed();
        let quiet = events.with("nothing was saved for a while");
        assert_eq!(quiet.len(), usize::from(is_long), "{quiet:?}");
        // 10.0 seconds.
        let begin = "WARN nothing was saved for a while step=quiet part=0 after_ms=100";
        assert!(
            quiet.iter().all(|line| line.starts_with(begin)),
            "{quiet:?}"
        );
    }
}

/// It waits for the only room there is, for longer than it may be quiet. Its time does not go by meanwhile (R15), and it can do nothing
/// about that.
#[tokio::test(start_paused = true)]
async fn r32_a_part_that_waits_for_room_is_not_quiet() {
    let (events, sim) = (Events::new(), Sim::new(1));
    sim.set_rooms(1);
    let work = async |cx: Cx<SimTx>| {
        let long = cx.step("long").tx(async |tx| {
            // The database ends a transaction of which it does not hear for a lease.
            for n in 0..10 {
                sleep(Duration::from_secs(10)).await;
                tx.insert("rows", n, "").await?;
            }
            Ok(())
        });
        let waits = async {
            sleep(Duration::from_secs(1)).await;
            let step = cx.step("waits").stall_limit(Duration::from_secs(60));
            step.tx(async |_| Ok(())).await
        };
        tokio::try_join!(long, waits)?;
        Ok(())
    };
    let job = async |p: Process| p.job(Job::new("job", 1), work).await;
    sim.process("a").start(job).await.completed();
    assert_eq!(events.with("nothing was saved for a while"), [""; 0]);
}

/// One item in ten is busy the first time. That is how a service works, and no reason to wake somebody up.
#[tokio::test(start_paused = true)]
async fn r32_busy_items_are_no_reason_for_a_warning() {
    for at_once in [1, 20] {
        let (events, sim) = (Events::new(), Sim::new(1));
        let busy = RefCell::new(BTreeSet::new());
        let p = sim.process("a");
        let numbers = p.numbers(1..=1000);
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("load").read(numbers).chunks(100).at_once(at_once);
            let items = items.map(async |n| {
                sleep(Duration::from_millis(20)).await;
                match n % 10 == 0 && busy.borrow_mut().insert(n) {
                    true => Err(passing("the service is busy")),
                    false => Ok(n),
                }
            });
            items.write(async |_, _| Ok(())).await?;
            Ok(())
        };
        let job = async |p: Process| p.job(Job::new("job", 1), work).await;
        p.start(job).await.completed();
        assert!(!events.with("DEBUG tries again").is_empty());
        assert_eq!(events.with("WARN"), [""; 0], "{at_once} at once");
    }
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
