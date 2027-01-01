//! What a start tells of its work: the rules R36 and R38 of docs/rules.md.

use batchwright::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Fut, Opened, RejectInfo, Room, RunInfo,
    RunQuery, Save, Settled, StartInfo, StepId, StepInfo, Store, Take, Unfinished, Work,
};
use batchwright::{
    BoxError, Cx, Error, ErrorKind, Job, Part, Progress, Report, Result, Times, passing,
};
use batchwright_testkit::events::Events;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde_json::Value;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::{LocalSet, spawn_local};
use tokio::time::{sleep, timeout};

const SECOND: Duration = Duration::from_secs(1);

/// A store that remembers what it was told to write down, and hands everything on to the one inside of it.
#[derive(Clone)]
struct Notes<S> {
    store: S,
    all: Arc<Mutex<Vec<Vec<Work>>>>,
}

impl<S> Notes<S> {
    fn around(store: S) -> Self {
        let all = Arc::default();
        Notes { store, all }
    }

    /// The rows as they are after the last call, by the names of their steps.
    fn rows(&self) -> BTreeMap<String, Work> {
        let all = self.all.lock().unwrap();
        let rows = all.iter().flatten().cloned();
        rows.map(|work| (work.step.to_string(), work)).collect()
    }
}

/// Hands these calls on.
macro_rules! hands_on {
    ($($name:ident($($arg:ident: $type:ty),*) -> $returns:ty;)*) => {
        $(#[allow(clippy::needless_lifetimes)]
        fn $name<'a>(&'a self, $($arg: $type),*) -> $returns {
            self.store.$name($($arg),*)
        })*
    };
}

impl<S: Store> Store for Notes<S> {
    type Tx = S::Tx;

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            self.store.note(run, start, work).await?;
            self.all.lock().unwrap().push(work.to_vec());
            Ok(())
        })
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        self.store.cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        self.store.words(error)
    }

    fn gone<'a>(&'a self, tx: &Self::Tx) -> Fut<'a, BoxError> {
        self.store.gone(tx)
    }

    hands_on! {
        open(
            job: &'a str, key: &'a str, params: &'a Value, start: i64, lease: Duration, alone: bool
        ) -> Fut<'a, Result<Opened>>;
        finish(
            run: i64, start: i64, ending: &'a Ending, begun: &'a [String]
        ) -> Fut<'a, Result<Vec<String>>>;
        unfinished(
            run: i64, within: &'a str, begun: &'a [String]
        ) -> Fut<'a, Result<Vec<Unfinished>>>;
        begun(run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>>;
        split(
            at: &'a StepId, start: i64, inputs: &'a [Value], around: Option<&'a Claim>, seen: &'a [String],
            formerly: &'a [String]
        ) -> Fut<'a, Result<Vec<String>>>;
        take(
            at: &'a StepId, start: i64, owner: i64, lease: Duration, except: &'a [i32], seen: &'a [String]
        ) -> Fut<'a, Result<Take>>;
        done(at: &'a StepId) -> Fut<'a, Result<Option<Done>>>;
        rejected(at: &'a StepId) -> Fut<'a, Result<u64>>;
        fail(
            at: &'a StepId, start: i64, failure: &'a str, formerly: &'a [String]
        ) -> Fut<'a, Result<()>>;
        beat(start: i64, lease: Duration, owners: &'a [(i64, Duration)]) -> Fut<'a, Result<Beat>>;
        release(owner: i64) -> Fut<'a, Result<()>>;
        room(is_urgent: bool) -> Fut<'a, Room>;
        begin(claim: &'a Claim) -> Fut<'a, Result<Self::Tx>>;
        has_savepoints() -> bool;
        savepoint(tx: &'a mut Self::Tx) -> Fut<'a, Result<(), CommitError>>;
        back_to_savepoint(
            tx: &'a mut Self::Tx, claim: &'a Claim
        ) -> Fut<'a, Result<(), CommitError>>;
        check(tx: &'a mut Self::Tx, claim: &'a Claim) -> Fut<'a, Result<(), CommitError>>;
        commit(tx: Self::Tx, claim: &'a Claim, save: &'a Save) -> Fut<'a, Result<(), CommitError>>;
        rollback(tx: Self::Tx) -> Fut<'a, ()>;
        settle(claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>>;
        abandon(job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;
        again(job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;
        unblock(job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;
        stop(job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>>;
        drop_step(job: &'a str, key: &'a str, step: &'a str) -> Fut<'a, Result<(), Error>>;
        runs(query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>>;
        find(job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>>;
        starts(run: i64, limit: u32) -> Fut<'a, Result<Vec<StartInfo>, Error>>;
        steps(run: i64) -> Fut<'a, Result<Vec<StepInfo>, Error>>;
        rejects(run: i64, skip: u64, limit: u32) -> Fut<'a, Result<Vec<RejectInfo>, Error>>;
        delete(ended: Duration) -> Fut<'a, Result<u64, Error>>;
    }
}

/// What a job was told while it worked.
#[derive(Clone, Default)]
struct Told(Arc<Mutex<Vec<Progress>>>);

impl Told {
    fn watch(&self, job: Job) -> Job {
        let all = Arc::clone(&self.0);
        job.watch(move |new| all.lock().unwrap().push(new.clone()))
    }

    fn all(&self) -> Vec<Progress> {
        self.0.lock().unwrap().clone()
    }

    /// The step, the part, how it has ended and how much was written, each time.
    fn lines(&self) -> Vec<String> {
        let lines = self.all().into_iter().map(|new| {
            let Progress {
                step, part, ending, ..
            } = new;
            let part = part.map(|part| format!("[{part}]")).unwrap_or_default();
            let what = step.map_or("the start".into(), |step| format!("{step}{part}"));
            format!(
                "{what} {} {}",
                ending.unwrap_or("goes on"),
                new.counts.written
            )
        });
        lines.collect()
    }

    /// All numbers together.
    fn sum(&self) -> (Counts, Times) {
        let (mut counts, mut times) = (Counts::default(), Times::default());
        for new in self.all() {
            counts += new.counts;
            times += new.times;
        }
        (counts, times)
    }
}

/// Work that takes some time.
async fn takes(time: Duration) -> Result<()> {
    sleep(time).await;
    Ok(())
}

async fn insert_all(tx: &mut SimTx, table: &str, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert(table, *n, "").await?;
    }
    Ok(())
}

/// Takes some time, and is called again the first time.
async fn busy_once(busy: &Cell<bool>) -> Result<()> {
    sleep(2 * SECOND).await;
    match busy.replace(false) {
        true => Err(passing("the service is busy")),
        false => Ok(()),
    }
}

/// A job with every kind of step. It is told to `told` how far it comes.
async fn everything(p: Process, told: &Told) -> Result<Report<()>, Error> {
    let busy = [(); 3].map(|()| Cell::new(true));
    let work = async |cx: Cx<SimTx>| {
        cx.each_start("token", async || busy_once(&busy[0]).await)
            .await?;
        cx.step("day")
            .run(async |_| busy_once(&busy[1]).await)
            .await?;
        let load = cx
            .step("load")
            .read(p.numbers(1..=7))
            .chunks(3)
            .max_rejects(1);
        let load = load.map(async |n| match n {
            5 => Err("5 is bad".into()),
            n => Ok(n),
        });
        load.write(async |tx, items| insert_all(tx, "rows", items).await)
            .await?;
        let files = cx.step("files").parts(async || Ok(vec![10, 20, 30]));
        let each = async |part: Part<SimTx>, file: i64| {
            let rows = part.step("rows").read(p.numbers(file..file + 5)).chunks(2);
            rows.write(async |tx, items| insert_all(tx, "files", items).await)
                .await?;
            part.step("end")
                .tx(async |_| busy_once(&busy[2]).await)
                .await?;
            Ok(())
        };
        files.each(2, each).await?;
        Ok(())
    };
    p.job(told.watch(Job::new("everything", "1")), work).await
}

/// The counts of the steps at the top, as the tables have them.
fn saved(sim: &Sim) -> Counts {
    let mut all = Counts::default();
    for part in sim.parts() {
        if !part.step.contains(" > ") {
            all += part.counts;
        }
    }
    all
}

// ----- R38, whoever watches the job -----

/// One process, or two that share the work, or one that goes on after another has died: everything that was saved was told, once. What the
/// process did not come to telling because it was killed is missing.
#[tokio::test(start_paused = true)]
async fn r38_whoever_adds_the_numbers_up_has_all_that_was_done() {
    for seed in 1..=5 {
        let (sim, told) = (Sim::new(seed), Told::default());
        let report = sim.process("a");
        let report = report
            .start(async |p| everything(p, &told).await)
            .await
            .ok();
        let (counts, times) = told.sum();
        assert_eq!(counts, saved(&sim));
        assert_eq!((counts.read, counts.written, counts.rejected), (22, 21, 1));
        // 3 chunks of numbers and 3 of each file, and all three functions were called once more.
        assert_eq!((times.chunks, times.tries), (12, 3));
        let mut of_steps = Times::default();
        for step in report
            .steps
            .iter()
            .filter(|step| !step.name.contains(" > "))
        {
            of_steps += step.times;
        }
        // What each start does is no step, and was called twice.
        of_steps.write += 4 * SECOND;
        assert_eq!((times.write, of_steps.write), (16 * SECOND, 16 * SECOND));

        let (sim, a, b) = (Sim::new(seed), Told::default(), Told::default());
        let (first, second) = (sim.process("a"), sim.process("b"));
        let first = first.start(async |p| everything(p, &a).await);
        let second = second.start(async |p| everything(p, &b).await);
        let (first, second) = tokio::join!(first, second);
        first.completed();
        second.completed();
        let mut both = a.sum().0;
        both += b.sum().0;
        assert_eq!(both, saved(&sim), "seed {seed}");
    }
}

/// After each save that gets the step further, at the end of each step, and at the end of the start. The last one of a step has what was not
/// told with its parts, such as the time in which it has waited.
#[tokio::test(start_paused = true)]
async fn r38_a_job_is_told_after_each_save_and_at_each_end() {
    let (sim, told) = (Sim::new(1), Told::default());
    let p = sim.process("a");
    p.start(async |p| everything(p, &told).await)
        .await
        .completed();
    let lines = told.lines();
    let expected = [
        "token completed 0",
        "day[0] goes on 0",
        "day completed 0",
        "load[0] goes on 3",
        "load[0] goes on 2",
        "load[0] goes on 1",
        "load completed 0",
    ];
    assert_eq!(lines[..7], expected, "{lines:#?}");
    // Two files at the same time.
    for file in 0..3 {
        let of_file = format!("files[{file}]");
        let lines = lines.iter().filter_map(|line| line.strip_prefix(&of_file));
        let expected = [
            " > rows[0] goes on 2",
            " > rows[0] goes on 2",
            " > rows[0] goes on 1",
            " > rows completed 0",
            " > end[0] goes on 0",
            " > end completed 0",
            // Its steps have told all that was written.
            " goes on 0",
        ];
        assert_eq!(Vec::from_iter(lines), expected, "{file}");
    }
    assert_eq!(
        lines[lines.len() - 2..],
        ["files completed 0", "the start completed 0"]
    );
    let all = told.all();
    let start = sim.starts()[0].start;
    for new in &all {
        let who = (&*new.job, &*new.key, new.run, new.start);
        assert_eq!(who, ("everything", "1", 1, start));
    }
    let elapsed = all.last().unwrap().elapsed;
    assert!(elapsed > 10 * SECOND && elapsed <= sim.elapsed());
}

/// An item that goes out is noted before that. Nobody has got any further with this.
#[tokio::test(start_paused = true)]
async fn r38_the_note_about_items_on_their_way_is_no_progress() {
    let (sim, told) = (Sim::new(1), Told::default());
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let mails = cx.step("mails").read(p.numbers(1..=4)).chunks(2);
            let send = async |items: &[i64], again| p.deliver(items, again).await;
            Ok(mails
                .send(batchwright::Doubt::Record, send)
                .await
                .map(drop)?)
        };
        p.job(told.watch(Job::new("job", "1")), work).await
    };
    sim.process("a").start(program).await.completed();
    let lines = told.lines();
    let chunks = lines.iter().filter(|line| *line == "mails[0] goes on 2");
    assert_eq!(chunks.count(), 2, "{lines:?}");
    // At most one more, if the source did not say with its last record that there is none behind it.
    assert!(lines.len() <= 5, "{lines:?}");
}

/// How a step has ended, and the start.
#[tokio::test(start_paused = true)]
async fn r38_a_job_is_told_how_its_steps_end() {
    let ends = async |fault: Option<Fault>, goes_on: bool| {
        let (sim, told) = (Sim::new(1), Told::default());
        let mut p = sim.process("a");
        if let Some(fault) = fault {
            p = p.on("works", 1, fault);
        }
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let work = async |_: &mut SimTx| p.point("works").await;
                let first = cx.step("first").tx(work).await;
                match first {
                    Err(error) if goes_on => cx.go_on_without(error).await?,
                    first => first?,
                }
                let second = async |_: &mut SimTx| Ok(());
                Ok(cx.step("second").tx(second).await?)
            };
            p.job(told.watch(Job::new("job", "1")), work).await
        };
        let _ = p.start(program).await;
        let ends = told.all().into_iter().filter_map(|new| {
            let step = new.step.unwrap_or_else(|| "the start".into());
            Some(format!("{step} {}", new.ending?))
        });
        ends.collect::<Vec<_>>()
    };
    let all = ["first completed", "second completed", "the start completed"];
    assert_eq!(ends(None, false).await, all);
    let fails = || Some(Fault::FailBefore(Cause::Other));
    let failed = ["first failed", "the start failed"];
    assert_eq!(ends(fails(), false).await, failed);
    let without = ["first failed", "second completed", "the start completed"];
    assert_eq!(ends(fails(), true).await, without);
    let stopped = ["first completed", "second stopped", "the start stopped"];
    assert_eq!(ends(Some(Fault::Stop), false).await, stopped);
}

/// A start that has nothing to do because the run is completed, and one that is refused.
#[tokio::test(start_paused = true)]
async fn r38_a_start_that_does_nothing_tells_nothing() {
    let (sim, told) = (Sim::new(1), Told::default());
    let start = async |params: i32| {
        let job = told.watch(Job::new("job", "1").params(&params));
        let work = async |cx: Cx<SimTx>| Ok(cx.step("one").tx(async |_| Ok(())).await?);
        let p = sim.process("a");
        let _ = p.start(async |p| p.job(job, work).await).await;
        std::mem::take(&mut *told.0.lock().unwrap()).len()
    };
    assert_eq!(start(1).await, 3);
    assert_eq!(start(1).await, 0);
    assert_eq!(start(2).await, 0);
}

/// Nothing of the run depends on it.
#[tokio::test(start_paused = true)]
async fn r38_a_watch_that_panics_is_not_called_any_more() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let calls = Arc::new(Mutex::new(0));
    let program = async |p: Process| {
        let calls = Arc::clone(&calls);
        let job = Job::new("job", "1").mask(|text| text.replace("secret", "***"));
        let job = job.watch(move |_| {
            *calls.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            panic!("a secret bug in the metrics");
        });
        let work = async |cx: Cx<SimTx>| {
            let load = cx.step("load").read(p.numbers(1..=7)).chunks(2);
            load.write(async |tx, items| insert_all(tx, "rows", items).await)
                .await?;
            Ok(())
        };
        p.job(job, work).await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(*calls.lock().unwrap_or_else(|e| e.into_inner()), 1);
    assert_eq!(sim.keys("rows").len(), 7);
    let warned = events.with("the job is not watched any more");
    let line = "WARN the job is not watched any more error=the function panicked: a *** bug in the metrics";
    assert_eq!(warned, [line]);
    assert_eq!(events.with("a function panicked"), [""; 0]);
}

/// Where the time goes: in the function, in the pause before its next try, and in the wait for a connection and for another process.
#[tokio::test(start_paused = true)]
async fn r38_the_times_say_where_the_time_goes() {
    let near = |time: Duration, secs: u64| {
        let whole = Duration::from_secs(secs);
        time >= whole && time < whole + SECOND / 2
    };
    // The calls with which a start asks again and again are no waiting.
    let most_of = |time: Duration, secs: u64| {
        let whole = Duration::from_secs(secs);
        time > whole * 9 / 10 && time <= whole
    };
    let sim = Sim::new(1);
    sim.set_rooms(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            // Each 10 seconds, or the database takes the transaction for dead.
            let slow = async |tx: &mut SimTx, name: &str| {
                for n in 0..3 {
                    sleep(10 * SECOND).await;
                    tx.upsert(name, n, "").await?;
                }
                Ok(())
            };
            let first = cx.step("first").tx(async |tx| slow(tx, "first").await);
            let second = async {
                sleep(SECOND).await;
                cx.step("second")
                    .tx(async |tx| slow(tx, "second").await)
                    .await
            };
            tokio::try_join!(first, second)?;
            let split = async || {
                sleep(5 * SECOND).await;
                Ok(vec![1, 2, 3])
            };
            let each = async |part: Part<SimTx>, _: i32| {
                let works = async |_| takes(7 * SECOND).await;
                Ok(part.run(works).await?)
            };
            Ok(cx
                .step("parts")
                .parts(split)
                .each(3, each)
                .await
                .map(drop)?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        // It begins when the first step is done, and waits for the second one, and for the parts.
        sleep(32 * SECOND).await;
        b.start(program).await
    };
    let (report, other) = tokio::join!(a.start(program), later);
    let (report, other) = (report.ok(), other.ok());
    let times = |report: &Report<()>, name: &str| {
        let step = report.steps.iter().find(|step| step.name == name);
        step.expect(name).times
    };
    let first = times(&report, "first");
    assert!(near(first.write, 30) && near(first.wait, 0), "{first:?}");
    let second = times(&report, "second");
    assert!(
        near(second.write, 30) && near(second.wait, 29),
        "{second:?}"
    );
    // Three parts at the same time count one by one.
    let parts = times(&report, "parts");
    assert!(near(parts.work, 5) && near(parts.write, 21), "{parts:?}");
    assert!(near(parts.wait, 0) && parts.save < SECOND, "{parts:?}");
    let waited = times(&other, "second");
    assert!(
        most_of(waited.wait, 29) && near(waited.write, 0),
        "{waited:?}"
    );
    // Both come to this one at the same time, and both ask what the parts are. Then the first one has all three.
    let waited = times(&other, "parts");
    assert!(near(waited.work, 5) && near(waited.wait, 7), "{waited:?}");
}

/// Two of three parts are somebody else's for 20 seconds. This process has done the third one after 5, and then all its workers wait.
/// That is the time of one.
#[tokio::test(start_paused = true)]
async fn r38_workers_that_wait_together_wait_once() {
    let sim = Sim::new(1);
    let program = async |p: Process, at_once: usize, secs: u64| {
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("parts").parts(async || Ok(vec![1, 2, 3]));
            let each = async |part: Part<SimTx>, _: i32| {
                let works = async |_| takes(Duration::from_secs(secs)).await;
                Ok(part.run(works).await?)
            };
            Ok(parts.each(at_once, each).await.map(drop)?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(SECOND).await;
        b.start(async |p| program(p, 3, 5).await).await
    };
    let first = a.start(async |p| program(p, 2, 21).await);
    let (first, second) = tokio::join!(first, later);
    first.completed();
    let waited = second.ok().steps[0].times.wait;
    assert!(waited > 13 * SECOND && waited < 16 * SECOND, "{waited:?}");
}

// ----- R38, the history -----

/// The rows are written with each heartbeat and at the end, one for each step at the top, with all that is inside of it.
#[tokio::test(start_paused = true)]
async fn r38_the_history_has_a_row_for_each_step() {
    let sim = Sim::new(1);
    let (told, a, b) = (Told::default(), sim.process("a"), sim.process("b"));
    let fails = Cell::new(true);
    let program = async |p: Process| {
        let store = Notes::around(p.clone());
        let job = Job::new("job", "1").stop_on(p.stopped());
        let job = job.mask(|text| text.replace("secret", "***"));
        let work = async |cx: Cx<SimTx>| {
            cx.each_start("token", async || takes(SECOND).await).await?;
            let load = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            load.write(async |_, _| takes(4 * SECOND).await).await?;
            let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
            let each = async |part: Part<SimTx>, n: i32| {
                let rows = part.step("rows").read(p.numbers(1..=5)).chunks(5);
                rows.write(async |_, _| Ok(())).await?;
                let end = async |_| match fails.get() && n == 2 {
                    true => Err("the secret service is away".into()),
                    false => Ok(()),
                };
                Ok(part.step("end").run(end).await?)
            };
            let files = files.each(1, each).await;
            fails.set(false);
            files?;
            cx.step("last").tx(async |_| Ok(())).await?;
            Ok(())
        };
        let ended = told.watch(job).run(&store, work).await;
        Ok::<_, Error>((store, ended.err()))
    };
    let (store, error) = a.start(program).await.ok();
    assert_eq!(error.unwrap().kind(), ErrorKind::Function);
    let row = |rows: &BTreeMap<String, Work>, name: &str| {
        let work = rows.get(name).unwrap_or_else(|| panic!("{name}: {rows:?}"));
        let counts = (work.counts.read, work.counts.written);
        (work.parts, counts, work.times.chunks, work.ending)
    };
    // The first heartbeat comes after 10 seconds, in the middle of the third chunk.
    let first = Notes::around(());
    let notes = store.all.lock().unwrap().clone();
    first.all.lock().unwrap().push(notes[0].clone());
    let rows = first.rows();
    assert_eq!(rows.keys().collect::<Vec<_>>(), ["load", "token"]);
    assert_eq!(row(&rows, "token"), (0, (0, 0), 0, Some("completed")));
    assert_eq!(row(&rows, "load"), (1, (6, 6), 2, None));
    assert_eq!((rows["load"].ended, &rows["load"].failure), (None, &None));
    let began = rows["load"].began;
    assert!(began > 8 * SECOND && began < 10 * SECOND, "{began:?}");

    let rows = store.rows();
    assert_eq!(
        rows.keys().collect::<Vec<_>>(),
        ["files", "load", "token"],
        "the last step was never begun"
    );
    assert_eq!(row(&rows, "load"), (1, (7, 7), 3, Some("completed")));
    assert_eq!(row(&rows, "files"), (3, (15, 15), 3, Some("failed")));
    let failure = rows["files"].failure.as_deref().expect("it has failed");
    let why = "step `files[1] > end` failed: the *** service is away";
    assert_eq!(failure, why);
    assert!(rows["files"].ended.is_some());
    // What has ended comes once.
    let times = |name: &str| {
        notes
            .iter()
            .flatten()
            .filter(|work| *work.step == *name)
            .count()
    };
    assert_eq!((times("token"), times("load"), times("files")), (1, 2, 1));

    // The next start has done one file and the last step. The others were done before.
    let (store, error) = b.start(program).await.ok();
    assert!(error.is_none(), "{error:?}");
    let rows = store.rows();
    assert_eq!(rows.keys().collect::<Vec<_>>(), ["files", "last", "token"]);
    assert_eq!(row(&rows, "files"), (1, (0, 0), 0, Some("completed")));
}

/// What became of a step that the job has dropped, and of one that it has left to a task of its own.
#[tokio::test(start_paused = true)]
async fn r38_a_step_that_was_left_has_an_end_in_the_history() {
    for stops in [false, true] {
        let sim = Sim::new(1);
        let store = Notes::around(sim.process("a"));
        let slow = async |_| {
            sleep(100 * SECOND).await;
            Ok(())
        };
        let (stop, asked) = tokio::sync::oneshot::channel::<()>();
        let job = Job::new("job", "1").stop_on(async {
            asked.await.expect("it is sent, or kept until the end");
        });
        let work = async |cx: Cx<SimTx>| {
            let dropped = timeout(SECOND, cx.step("dropped").run(slow)).await;
            assert!(dropped.is_err());
            let left = cx.step("left");
            spawn_local(async move { left.run(async |_| slow(false).await).await });
            sleep(SECOND).await;
            if stops {
                stop.send(()).unwrap();
                sleep(SECOND).await;
            }
            Ok(())
        };
        let error = LocalSet::new().run_until(job.run(&store, work)).await;
        assert!(error.is_err());
        let rows = store.rows();
        let ends = ["dropped", "left"].map(|name| (rows[name].ended.is_some(), rows[name].ending));
        let left = if stops { "stopped" } else { "failed" };
        assert_eq!(ends, [(true, Some("failed")), (true, Some(left))]);
    }
}

/// The role has no right to the table, or the database does not answer. One line in the log is enough, the heart goes on beating, and the run
/// is completed.
#[tokio::test(start_paused = true)]
async fn r38_nothing_depends_on_the_history() {
    let faults = [
        Fault::FailBefore(Cause::Other),
        Fault::FailBefore(Cause::Passing),
        Fault::HangBefore,
    ];
    for fault in faults {
        let (events, sim) = (Events::new(), Sim::new(1));
        let p = (1..=6).fold(sim.process("a"), |p, nth| p.on("note", nth, fault.clone()));
        let work = async |cx: Cx<SimTx>| {
            let slow = async |_| takes(55 * SECOND).await;
            Ok(cx.step("slow").run(slow).await?)
        };
        // Not through `start`, because some of the faults do not happen: nobody tries again what cannot work.
        let report = p.job(Job::new("job", "1"), work).await.unwrap();
        assert!(!report.already_completed && sim.completed());
        let is_hopeless = fault == Fault::FailBefore(Cause::Other);
        let points = p.points();
        let times = |name: &str| points.iter().filter(|point| point.name == name).count();
        assert!((6..=7).contains(&times("beat")), "{fault:?}");
        assert_eq!(times("finish"), 1, "{fault:?}");
        assert_eq!(times("note") == 1, is_hopeless, "{fault:?}");
        let warned = events.with("the history cannot be written");
        assert_eq!(warned.len(), 1, "{fault:?}: {warned:?}");
        assert!(warned[0].starts_with("WARN"), "{warned:?}");
        // The end of the start does not wait for long: a tenth of a lease before it is noted, and one after that.
        assert!(sim.elapsed() < 62 * SECOND, "{:?}", sim.elapsed());
    }
}

/// The step ends before the second heartbeat, and the call after that gets lost. The next one has the row once more.
#[tokio::test(start_paused = true)]
async fn r38_a_row_that_could_not_be_written_comes_again() {
    let sim = Sim::new(1);
    let lost = Fault::FailBefore(Cause::Passing);
    let p = sim.process("a").on("note", 2, lost);
    let program = async |p: Process| {
        let store = Notes::around(p.clone());
        let work = async |cx: Cx<SimTx>| {
            for (name, secs) in [("short", 15), ("long", 20)] {
                let works = async |_| takes(Duration::from_secs(secs)).await;
                cx.step(name).run(works).await?;
            }
            Ok(())
        };
        let report = Job::new("job", "1").run(&store, work).await?;
        assert!(!report.already_completed);
        Ok::<_, Error>(store)
    };
    let store = p.start(program).await.ok();
    let ends = store.rows().into_values().map(|work| work.ending);
    assert_eq!(Vec::from_iter(ends), [Some("completed"); 2]);
}

/// A call that is still on its way when the start ends is not overtaken, or an older row would come last.
#[tokio::test(start_paused = true)]
async fn r38_the_last_row_is_the_newest_one() {
    let sim = Sim::new(1);
    let p = sim.process("a").on("note", 2, Fault::Late(2));
    let program = async |p: Process| {
        let store = Notes::around(p.clone());
        let work = async |cx: Cx<SimTx>| {
            let slow = async |_| takes(21 * SECOND).await;
            Ok(cx.step("slow").run(slow).await?)
        };
        let report = Job::new("job", "1").run(&store, work).await?;
        assert!(!report.already_completed);
        Ok::<_, Error>(store)
    };
    let store = p.start(program).await.ok();
    sleep(5 * SECOND).await;
    assert_eq!(store.rows()["slow"].ending, Some("completed"));
}

/// The call before the end of the start gets lost. Once the end is noted the rows are written as well.
#[tokio::test(start_paused = true)]
async fn r38_the_last_rows_are_written_once_the_database_is_back() {
    for fails in [false, true] {
        let sim = Sim::new(1);
        let lost = Fault::FailBefore(Cause::Passing);
        let p = sim.process("a").on("note", 1, lost);
        let program = async |p: Process| {
            let store = Notes::around(p.clone());
            let work = async |cx: Cx<SimTx>| {
                cx.step("one").run(async |_| Ok(())).await?;
                match fails {
                    true => Err("it does not work".into()),
                    false => Ok(()),
                }
            };
            let ended = Job::new("job", "1").run(&store, work).await;
            Ok::<_, Error>((store, ended.is_err()))
        };
        let (store, has_failed) = p.start(program).await.ok();
        assert_eq!(has_failed, fails);
        assert_eq!(store.rows()["one"].ending, Some("completed"));
        let names = Vec::from_iter(p.points().iter().map(|point| point.name));
        let last = &names[names.len() - 3..];
        assert_eq!(last, ["note", "finish", "note"], "{names:?}");
        let ending = if fails { "failed" } else { "completed" };
        assert_eq!(sim.starts()[0].ending, Some(ending));
    }
}

// ----- R36 -----

/// In each start that calls the function of the job, and in each process, but it is no step.
#[tokio::test(start_paused = true)]
async fn r36_each_start_does_it_and_it_is_no_step() {
    let (sim, calls) = (Sim::new(1), RefCell::new(vec![]));
    let program = async |p: Process, name: &'static str, secs: u64| {
        let work = async |cx: Cx<SimTx>| {
            // Nobody has to turn this into JSON.
            struct Token(f64);
            let token = cx.each_start("token", async || {
                calls.borrow_mut().push(name);
                Ok(Token(f64::INFINITY))
            });
            assert!(token.await?.0.is_infinite());
            let slow = async |_| {
                p.point("works").await?;
                takes(Duration::from_secs(secs)).await
            };
            Ok(cx.step("slow").run(slow).await?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim
        .process("a")
        .on("works", 1, Fault::FailBefore(Cause::Other));
    a.start(async |p| program(p, "a", 5).await).await.error();
    let (b, c) = (sim.process("b"), sim.process("c"));
    let (b, c) = tokio::join!(
        b.start(async |p| program(p, "b", 5).await),
        c.start(async |p| program(p, "c", 5).await)
    );
    for report in [b.ok(), c.ok()] {
        let steps = Vec::from_iter(report.steps.iter().map(|step| &*step.name));
        assert_eq!(steps, ["slow"]);
    }
    sim.process("d")
        .start(async |p| program(p, "d", 5).await)
        .await
        .completed();
    let mut calls = calls.into_inner();
    calls.sort();
    assert_eq!(calls, ["a", "b", "c"]);
    assert_eq!(sim.steps().len(), 1);
}

/// No step waits for it (R8), and a step that an older program has called like this is not taken for it.
#[tokio::test(start_paused = true)]
async fn r36_a_step_does_not_wait_for_what_each_start_does() {
    let sim = Sim::new(1);
    let with = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            cx.each_start("token", async || Ok(())).await?;
            p.point("killed").await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("killed", 1, Fault::DieBefore);
    assert!(a.start(with).await.died());
    let without = async |p: Process| {
        let work = async |cx: Cx<SimTx>| Ok(cx.step("other").run(async |_| Ok(())).await?);
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("b").start(without).await.completed();
    assert!(sim.elapsed() < 2 * SECOND, "{:?}", sim.elapsed());

    // The other way round the step is open, and nobody does it.
    let sim = Sim::new(1);
    let as_a_step = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let killed = async |_| p.point("killed").await;
            Ok(cx.step("token").run(killed).await?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("killed", 1, Fault::DieBefore);
    assert!(a.start(as_a_step).await.died());
    for (has_step, kind) in [(false, ErrorKind::Unfinished), (true, ErrorKind::Changed)] {
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                cx.each_start("token", async || Ok(())).await?;
                if has_step {
                    cx.step("new").run(async |_| Ok(())).await?;
                }
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = sim.process("b").start(program).await.error();
        assert_eq!(error.kind(), kind, "{error:?}");
        assert!(error.to_string().contains("`token`"), "{error:?}");
    }
}

/// A passing error is tried again for the patience of the job. Any other one comes back, and the job can go on after it, because nothing of
/// this is kept.
#[tokio::test(start_paused = true)]
async fn r36_it_is_tried_again_and_its_error_ends_nothing() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let calls = Cell::new(0);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let busy = async || {
                calls.set(calls.get() + 1);
                match calls.get() {
                    1 | 2 => Err(passing("busy")),
                    n => Ok(n),
                }
            };
            assert_eq!(cx.each_start("busy", busy).await?, 3);
            let fails = async || Err::<(), _>("there is no space left".into());
            let error = cx.each_start("space", fails).await.expect_err("it fails");
            let why = "`space`, which each start does, failed: there is no space left";
            assert_eq!(format!("{error:?}"), why);
            assert_eq!(error.kind(), ErrorKind::Function);
            // It may be tried again like a step, and not once it has worked.
            cx.each_start("space", async || Ok(())).await?;
            Ok(cx.step("one").run(async |_| Ok(())).await?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(events.with("tries again").len(), 2);
    let failed = events.with("what each start does has failed");
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(failed[0].starts_with("WARN") && failed[0].contains("step=space error="));
    let done = events.with("INFO what each start does is done step=busy elapsed_ms=");
    assert_eq!(done.len(), 1, "{done:?}");
}

/// The names of these and of the steps at the top are one set.
#[tokio::test(start_paused = true)]
async fn r36_its_name_is_no_other_name_of_the_start() {
    /// Whether these are steps, one after the other.
    async fn refused(name: &str, are_steps: &[bool]) -> String {
        let sim = Sim::new(1);
        let work = async |cx: Cx<SimTx>| {
            for is_step in are_steps {
                // The job cannot hide it (R30).
                let _ = match is_step {
                    true => cx.step(name).run(async |_| Ok(())).await,
                    false => cx.each_start(name, async || Ok(())).await,
                };
            }
            Ok(())
        };
        let job = async |p: Process| p.job(Job::new("job", "1"), work).await;
        let error = sim.process("a").start(job).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        error.to_string()
    }
    for are_steps in [[false, false], [false, true], [true, false]] {
        let said = refused("one", &are_steps).await;
        assert_eq!(said, "two steps are called `one`", "{are_steps:?}");
    }
    for name in ["", "a > b", "a\nb"] {
        let said = refused(name, &[false]).await;
        assert!(said.contains("1 to 200 bytes"), "{name:?}: {said}");
    }
}

/// After the wish to stop it does not begin. One that is under way comes to its end, and so do the steps beside it.
#[tokio::test(start_paused = true)]
async fn r36_it_does_not_begin_after_the_wish_to_stop() {
    for before in [true, false] {
        let (sim, calls) = (Sim::new(1), Cell::new(0));
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                if before {
                    p.stop();
                    sleep(SECOND).await;
                }
                let slow = async || {
                    calls.set(calls.get() + 1);
                    p.stop();
                    sleep(5 * SECOND).await;
                    calls.set(calls.get() + 1);
                    Ok(())
                };
                cx.each_start("slow", slow).await?;
                Ok(cx.step("one").run(async |_| Ok(())).await?)
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = sim.process("a").start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
        assert_eq!(calls.get(), if before { 0 } else { 2 });
        assert!(sim.steps().is_empty());
    }
}

/// The step beside it ends because of the wish to stop, and waits for it, or its error could make the job drop it in the middle.
#[tokio::test(start_paused = true)]
async fn r36_a_stop_waits_for_what_each_start_does() {
    let (sim, is_done) = (Sim::new(1), Cell::new(false));
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let slow = cx.each_start("slow", async || {
                sleep(10 * SECOND).await;
                is_done.set(true);
                Ok(())
            });
            let load = async {
                let load = cx.step("load").read(p.numbers(1..=100)).chunks(1);
                let write = async |_: &mut SimTx, items: &[i64]| {
                    sleep(SECOND).await;
                    if items[0] == 3 {
                        p.stop();
                    }
                    Ok(())
                };
                load.write(write).await
            };
            tokio::try_join!(slow, load)?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert!(is_done.get());
}

/// It has the time of a part, and is cut off with the start if the job has left it to a task of its own.
#[tokio::test(start_paused = true)]
async fn r36_it_does_not_go_on_for_ever() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let never = async || std::future::pending::<Result<()>>().await;
            Ok(cx.each_start("never", never).await?)
        };
        let job = Job::new("job", "1").stall_limit(60 * SECOND);
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error:?}");
    assert!(error.to_string().contains("`never`, which each start does"));
    assert!(sim.elapsed() < 62 * SECOND);

    let (sim, goes_on) = (Sim::new(1), Arc::new(Mutex::new(0)));
    let count = Arc::clone(&goes_on);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            spawn_local(async move {
                let ticks = async || loop {
                    sleep(SECOND).await;
                    *count.lock().unwrap() += 1;
                };
                let _: Result<(), Error> = cx.each_start("ticks", ticks).await;
            });
            sleep(3 * SECOND).await;
            Ok(())
        };
        let report = p.job(Job::new("job", "1"), work).await;
        sleep(20 * SECOND).await;
        report
    };
    let all = LocalSet::new();
    all.run_until(sim.process("a").start(program))
        .await
        .completed();
    assert!(*goes_on.lock().unwrap() <= 3);
}

/// The step beside it is finished, the start is noted as failed, and the panic goes on after that (R5).
#[tokio::test(start_paused = true)]
async fn r36_a_panic_of_it_is_an_error() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let broken = cx.each_start("token", async || -> Result<()> { panic!("a bug") });
            let load = cx.step("load").tx(async |tx| {
                sleep(SECOND).await;
                tx.insert("rows", 1, "").await
            });
            let (broken, load) = tokio::join!(broken, load);
            load?;
            Ok(broken?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let p = sim.process("a");
    let end = AssertUnwindSafe(p.start(program)).catch_unwind().await;
    assert!(end.is_err());
    assert_eq!(sim.keys("rows"), [1]);
    let start = sim.starts().remove(0);
    let why = "`token`, which each start does, failed: the function panicked: a bug";
    assert_eq!(
        (start.ending, start.failure.as_deref()),
        (Some("failed"), Some(why))
    );
}

/// Whatever happens, the run gets completed, and every start that came to it has done this.
#[test]
fn r36_a_run_gets_completed_whatever_happens_to_it() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            cx.each_start("token", async || p.point("token").await)
                .await?;
            let load = cx.step("load").read(p.numbers(1..=4)).chunks(2);
            load.write(async |tx, items| insert_all(tx, "rows", items).await)
                .await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let check = |sim: &Sim, _: &Case| assert_eq!(sim.keys("rows"), [1, 2, 3, 4]);
    for processes in [1, 2] {
        Explorer::new(program, check).processes(processes).run();
    }
}
