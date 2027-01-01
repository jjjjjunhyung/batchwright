//! What a panic of a function of the job means: the rules R5, R13, R14, R19, R20 and R31.

use batchwright::store::Cause;
use batchwright::{Cx, Error, ErrorKind, Job, Part, Report, Result, passing};
use batchwright_testkit::events::Events;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde::{Serialize, Serializer};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::error::Error as StdError;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use tokio::time::sleep;

/// Far less than a lease. A start that takes longer has waited for one.
const AT_ONCE: Duration = Duration::from_secs(1);

/// What a start came to, or the text of the panic that has come out of it.
async fn ended<T>(
    p: Process,
    program: impl AsyncFnOnce(Process) -> Result<Report<T>, Error>,
) -> Result<End<Report<T>>, String> {
    let ended = AssertUnwindSafe(p.start(program)).catch_unwind().await;
    ended.map_err(|panic| said(&*panic))
}

fn said(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().cloned();
    text.or_else(|| panic.downcast_ref::<&str>().map(ToString::to_string))
        .expect("it says something")
}

/// Panics, unless the program was repaired.
fn bug(is_there: bool) {
    assert!(!is_there, "a bug");
}

/// A function that always does.
fn panics() -> Result<()> {
    panic!("a bug")
}

/// How the starts ended and why, in the order in which they began.
fn endings(sim: &Sim) -> Vec<(&'static str, String)> {
    let starts = sim.starts().into_iter();
    let endings = starts.map(|start| {
        let ending = start.ending.expect("it has ended");
        (ending, start.failure.unwrap_or_default())
    });
    endings.collect()
}

/// Six files, each of them one transaction. The first one panics.
async fn files(p: Process, has_bug: bool, at_once: usize) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok((0..6).collect()));
        let each = async |part: Part<SimTx>, file: i64| {
            let work = async |tx: &mut SimTx| {
                p.point("writing").await?;
                bug(has_bug && file == 0);
                tx.insert("files", file, "").await
            };
            Ok(part.tx(work).await?)
        };
        files.each(at_once, each).await?;
        Ok(())
    };
    p.job(Job::new("files", "1"), work).await
}

/// The other five are done in the first start. The part counts as one with an error and not as one that kills its processes, so the
/// repaired program goes on at once, however often it was started before.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_panics_does_not_stop_the_others() {
    for at_once in [1, 3, 6] {
        let sim = Sim::new(1);
        for start in 1..=7 {
            let p = sim.process(&start.to_string());
            let end = ended(p, async |p| files(p, true, at_once).await).await;
            assert_eq!(end.err().as_deref(), Some("a bug"), "{}", sim.log());
            let mut written = sim.keys("files");
            written.sort();
            assert_eq!(written, [1, 2, 3, 4, 5], "start {start}, {at_once} at once");
        }
        for (ending, failure) in endings(&sim) {
            let why = "step `files`, part 0 failed: the function panicked: a bug";
            assert_eq!((ending, &*failure), ("failed", why));
        }
        let lease = &sim.leases()[0];
        assert_eq!((lease.owner, lease.vanished), (0, 0), "{lease:?}");
        let end = ended(sim.process("b"), async |p| files(p, false, at_once).await);
        end.await.expect("no panic").completed();
        assert_eq!(sim.keys("files").len(), 6);
        assert!(sim.elapsed() < AT_ONCE, "{:?}", sim.elapsed());
    }
}

/// Each of them takes the part that the other one has given back, and panics as well. Nobody waits for a lease.
#[tokio::test(start_paused = true)]
async fn r14_a_part_that_panics_in_two_processes_does_not_stop_the_others() {
    for seed in 1..=10 {
        let sim = Sim::new(seed);
        let (a, b) = (sim.process("a"), sim.process("b"));
        let program = async |p| files(p, true, 2).await;
        let (first, second) = tokio::join!(ended(a, program), ended(b, program));
        for end in [first, second] {
            assert_eq!(end.err().as_deref(), Some("a bug"), "{}", sim.log());
        }
        assert_eq!(sim.keys("files").len(), 5, "{}", sim.log());
        let c = sim.process("c");
        let end = ended(c, async |p| files(p, false, 2).await).await;
        end.expect("no panic").completed();
        assert!(sim.elapsed() < AT_ONCE * 2, "{}", sim.log());
    }
}

/// Whatever happens beside the panic, the others are done in the end, and a start that lives says how it ended and keeps nothing.
#[test]
fn r14_a_part_that_panics_does_not_stop_the_others_whatever_happens() {
    let program = async |p| {
        let ended = AssertUnwindSafe(files(p, true, 2)).catch_unwind().await;
        ended.unwrap_or_else(|panic| Err(Error::new(ErrorKind::Function, said(&*panic))))
    };
    let check = |sim: &Sim, _: &Case| {
        let mut written = sim.keys("files");
        written.sort();
        assert_eq!(written, [1, 2, 3, 4, 5]);
    };
    for processes in [1, 2] {
        let explorer = Explorer::new(program, check).fails();
        // A start that is asked to stop leaves the others to the next one, and so does one whose work a failover takes back. Here
        // nobody starts the job again once a start without a fault has ended.
        let faults = Fault::all().into_iter();
        let faults = faults.filter(|fault| !matches!(fault, Fault::Stop | Fault::Failover(_)));
        explorer.faults(faults).processes(processes).run();
    }
}

/// The input of a part, whose code for JSON can have a bug.
#[derive(serde::Deserialize)]
#[serde(from = "i64")]
struct Input(i64, bool);

impl From<i64> for Input {
    fn from(n: i64) -> Self {
        Input(n, false)
    }
}

impl Serialize for Input {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        bug(self.1);
        serializer.serialize_i64(self.0)
    }
}

/// A job in which the function at this place panics, unless the program was repaired.
async fn one_bug(p: Process, place: &str, has_bug: bool) -> Result<Report<()>, Error> {
    let is_here = |here: &str| bug(has_bug && place == here);
    let work = async |cx: Cx<SimTx>| {
        cx.step("first").run(async |_| Ok(())).await?;
        is_here("outside");
        let run = async |_| {
            is_here("run");
            Ok(1)
        };
        let day: i32 = cx.step("day").run(run).await?;
        let tx = async |tx: &mut SimTx| {
            tx.insert("rows", 0, "").await?;
            is_here("tx");
            Ok(())
        };
        cx.step("sum").tx(tx).await?;
        let split = async || {
            is_here("split");
            let has_bug = has_bug && place == "input";
            Ok(vec![Input(1, false), Input(2, has_bug)])
        };
        let each = async |part: Part<SimTx>, Input(n, _): Input| {
            bug(has_bug && place == "part" && n == 1);
            let inner = async |tx: &mut SimTx| {
                tx.insert("rows", n, "").await?;
                bug(has_bug && place == "inner" && n == 1);
                Ok(())
            };
            part.step("inner").tx(inner).await?;
            Ok(())
        };
        cx.step("parts").parts(split).each(2, each).await?;
        assert_eq!(day, 1);
        Ok(())
    };
    p.job(Job::new("job", "1"), work).await
}

/// The start has ended as a failed one, with the text of the panic and its place, and the panic goes on after that. The next one goes on at
/// once. Nothing is there twice, and nothing of what has failed.
#[tokio::test(start_paused = true)]
async fn r5_a_start_whose_function_panics_has_failed_and_the_panic_goes_on() {
    let places = [
        ("outside", "`job` failed"),
        ("run", "step `day` failed"),
        ("tx", "step `sum` failed"),
        ("split", "cannot split step `parts`"),
        ("input", "cannot split step `parts`"),
        ("part", "step `parts`, part 0 failed"),
        ("inner", "step `parts[0] > inner` failed"),
    ];
    for (place, name) in places {
        let sim = Sim::new(1);
        for start in ["a", "b"] {
            let end = ended(sim.process(start), async |p| one_bug(p, place, true).await);
            assert_eq!(end.await.err().as_deref(), Some("a bug"), "{place}");
        }
        for (ending, failure) in endings(&sim) {
            let why = format!("{name}: the function panicked: a bug");
            assert_eq!((ending, failure), ("failed", why), "{place}");
        }
        let c = sim.process("c");
        let end = ended(c, async |p| one_bug(p, place, false).await).await;
        end.expect("no panic").completed();
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, [0, 1, 2], "{place}");
        assert!(sim.elapsed() < AT_ONCE, "{place}: {:?}", sim.elapsed());
    }
}

/// What the job does about a step that has panicked.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Then {
    /// Goes on without it.
    Without,
    /// Goes on without the step around it.
    WithoutAround,
    /// Comes to it once more, and then it works.
    Again,
    /// Comes to the step around it once more.
    AgainAround,
    /// The same if it was the function that splits the step.
    AgainSplit,
}

const ALL: [Then; 5] = [
    Then::Without,
    Then::WithoutAround,
    Then::Again,
    Then::AgainAround,
    Then::AgainSplit,
];

/// The first step panics once, and the job goes on. `end` is what the job does after that.
async fn goes_on(
    p: Process,
    then: Then,
    end: impl AsyncFn(&Cx<SimTx>) -> Result<()>,
) -> Result<Report<()>, Error> {
    let calls = Cell::new(0);
    let fails_once = async |tx: &mut SimTx| {
        calls.set(calls.get() + 1);
        tx.insert("rows", calls.get(), "").await?;
        bug(calls.get() == 1);
        Ok(())
    };
    let work = async |cx: Cx<SimTx>| {
        let step = async || match then {
            Then::AgainSplit => {
                let split = async || {
                    calls.set(calls.get() + 1);
                    bug(calls.get() == 1);
                    Ok(vec![1])
                };
                let each = async |part: Part<SimTx>, n: i64| {
                    let insert = async |tx: &mut SimTx| tx.insert("rows", n, "").await;
                    Ok(part.tx(insert).await?)
                };
                let parts = cx.step("step").parts(split);
                parts.each(1, each).await.map(drop)
            }
            Then::WithoutAround | Then::AgainAround => {
                let each =
                    async |part: Part<SimTx>, _: i32| Ok(part.step("inner").tx(fails_once).await?);
                let parts = cx.step("step").parts(async || Ok(vec![1]));
                parts.each(1, each).await.map(drop)
            }
            _ => cx.step("step").tx(fails_once).await,
        };
        let error = step().await.expect_err("it panics the first time");
        match then {
            Then::Without | Then::WithoutAround => cx.go_on_without(error).await?,
            _ => step().await?,
        }
        end(&cx).await
    };
    p.job(Job::new("job", "1"), work).await
}

/// The run is completed, so nobody has to hear of the panic as one. But it was a bug, so there is a warning.
#[tokio::test(start_paused = true)]
async fn r5_a_panic_does_not_go_on_if_the_job_has_gone_on() {
    for then in ALL {
        let (events, sim) = (Events::new(), Sim::new(1));
        let p = sim.process("a");
        let end = ended(p, async |p| goes_on(p, then, async |_| Ok(())).await);
        end.await.expect("no panic").completed();
        let warned = events.with("a function panicked, and the job has gone on");
        assert_eq!(warned.len(), 1, "{then:?}: {warned:?}");
        assert!(warned[0].starts_with("WARN"), "{then:?}: {warned:?}");
        assert!(
            warned[0].contains("error=the function panicked: a bug"),
            "{then:?}: {warned:?}"
        );
        let step = match then {
            Then::WithoutAround | Then::AgainAround => "step=step[0] > inner",
            _ => "step=step",
        };
        assert!(warned[0].contains(step), "{then:?}: {warned:?}");
    }
}

/// Another step fails after that. The error is about that one, and so is a panic that goes on.
#[tokio::test(start_paused = true)]
async fn r5_only_a_panic_goes_on_that_the_job_has_not_got_over() {
    for then in ALL {
        let sim = Sim::new(1);
        let fails = async |cx: &Cx<SimTx>| {
            let broken = async |_| Err::<(), _>("the service is broken".into());
            Ok(cx.step("next").run(broken).await?)
        };
        let end = ended(sim.process("a"), async |p| goes_on(p, then, fails).await);
        let error = end.await.expect("no panic").error();
        assert!(
            format!("{error:?}").contains("the service is broken"),
            "{then:?}: {error:?}"
        );

        let sim = Sim::new(1);
        let panics = async |cx: &Cx<SimTx>| {
            let work = async |_| -> Result<()> { panic!("another bug") };
            Ok(cx.step("next").run(work).await?)
        };
        let end = ended(sim.process("a"), async |p| goes_on(p, then, panics).await);
        let said = end.await.err();
        assert_eq!(said.as_deref(), Some("another bug"), "{then:?}");
    }
}

/// The job has hidden the panic in an error of its own, or has not said anything about it. The step is not done, so it was a bug in the
/// end.
#[tokio::test(start_paused = true)]
async fn r5_a_panic_goes_on_although_the_job_hides_it() {
    for says_so in [false, true] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let step = cx.step("step").run(async |_| {
                    bug(true);
                    Ok(())
                });
                match step.await {
                    Err(_) if says_so => Err("the import does not work".into()),
                    _ => Ok(()),
                }
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = ended(sim.process("a"), program).await;
        assert_eq!(end.err().as_deref(), Some("a bug"));
        let (ending, failure) = endings(&sim).remove(0);
        let why = match says_so {
            true => "the import does not work",
            false => "step `step` was begun",
        };
        assert_eq!(ending, "failed");
        assert!(failure.contains(why), "{failure}");
    }
}

/// The start ends as stopped, and its error says what went wrong beside that. Whoever has asked it to stop does not get a panic.
#[tokio::test(start_paused = true)]
async fn r5_a_panic_does_not_go_on_after_the_wish_to_stop() {
    let sim = Sim::new(1);
    let program = async |p: Process, has_bug: bool| {
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("files").parts(async || Ok(vec![0, 1]));
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    bug(has_bug && n == 0);
                    tx.insert("files", n, "").await?;
                    p.point("written").await
                };
                part.step("one").tx(work).await?;
                part.step("two").run(async |_| Ok(())).await?;
                Ok(())
            };
            Ok(parts.each(2, each).await.map(drop)?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("written", 1, Fault::Stop);
    let end = ended(a, async |p| program(p, true).await).await;
    let error = end.expect("no panic").error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert!(
        format!("{error:?}").contains("the function panicked: a bug"),
        "{error:?}"
    );
    let end = ended(sim.process("b"), async |p| program(p, false).await);
    end.await.expect("no panic").completed();
    assert!(sim.elapsed() < AT_ONCE);
}

/// Another process has taken the part over and done its work, while `a` was frozen. When `a` wakes up it panics, and that does not matter
/// any more.
#[tokio::test(start_paused = true)]
async fn r5_a_panic_with_a_part_that_was_lost_does_not_go_on() {
    let sim = Sim::new(1);
    let program = async |p: Process, has_bug: bool| {
        let work = async |cx: Cx<SimTx>| {
            let work = async |tx: &mut SimTx| {
                tx.insert("rows", 1, "").await?;
                p.point("written").await?;
                bug(has_bug);
                Ok(())
            };
            Ok(cx.step("step").tx(work).await?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("written", 1, Fault::FreezeBefore(50));
    let b = sim.process("b");
    let later = async {
        sleep(Duration::from_secs(1)).await;
        ended(b, async |p| program(p, false).await).await
    };
    let first = ended(a, async |p| program(p, true).await);
    let (first, second) = tokio::join!(first, later);
    second.expect("no panic").completed();
    first.expect("no panic").completed();
    assert_eq!(sim.keys("rows"), [1]);
}

/// The function commits by itself and panics after that. The database is asked about it, so its rows are there once, although the job
/// comes to the step once more.
#[tokio::test(start_paused = true)]
async fn r20_a_function_that_has_ended_its_transaction_and_panics_is_not_called_again() {
    let sim = Sim::new(1);
    let (calls, errors) = (Cell::new(0), RefCell::new(vec![]));
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let own = async |tx: &mut SimTx| {
                calls.set(calls.get() + 1);
                tx.insert("rows", calls.get(), "").await?;
                tx.commit().await?;
                bug(true);
                Ok(())
            };
            for _ in 0..2 {
                let error = cx.step("step").tx(own).await.expect_err("it is over");
                errors.borrow_mut().push(format!("{error:?}"));
            }
            Err::<(), _>("twice".into())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let end = ended(sim.process("a"), program).await;
    assert_eq!(end.err().as_deref(), Some("a bug"));
    let errors = errors.into_inner();
    assert_eq!((calls.get(), sim.keys("rows")), (1, vec![1]), "{errors:?}");
    let [first, second] = errors.as_slice() else {
        panic!("{errors:?}")
    };
    let why = "the function has ended the transaction it was given: the function panicked: a bug";
    assert!(first.ends_with(why), "{first}");
    assert!(
        second.contains("does not call its function again") && second.ends_with(why),
        "{second}"
    );
}

/// The transaction was open, so nothing of it is there, and the step is done with the second call.
#[tokio::test(start_paused = true)]
async fn r20_a_function_that_panics_in_an_open_transaction_can_be_called_again() {
    let sim = Sim::new(1);
    let end = ended(sim.process("a"), async |p| {
        goes_on(p, Then::Again, async |_| Ok(())).await
    });
    end.await.expect("no panic").completed();
    assert_eq!(sim.keys("rows"), [2]);
}

/// Also if a function around it says that it passes, and if the database does not say what became of the transaction.
#[tokio::test(start_paused = true)]
async fn r19_a_panic_is_never_tried_again() {
    for (place, lost) in [
        ("run", false),
        ("tx", false),
        ("tx", true),
        ("around", false),
    ] {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let mut a = sim.process("a");
        if lost {
            a = a.on("check", 1, Fault::FailBefore(Cause::Passing));
        }
        let program = async |p: Process| {
            let panics = || {
                calls.set(calls.get() + 1);
                bug(true);
                Ok(())
            };
            let work = async |cx: Cx<SimTx>| {
                let step = cx.step("step");
                match place {
                    "run" => step.run(async |_| panics()).await?,
                    "tx" => step.tx(async |_| panics()).await?,
                    _ => {
                        let inner = async |_| {
                            let inner = cx.step("inner").run(async |_| panics()).await;
                            inner.map_err(passing)
                        };
                        step.run(inner).await?;
                    }
                }
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = ended(a, program).await;
        assert_eq!(end.err().as_deref(), Some("a bug"), "{place}");
        assert_eq!(calls.get(), 1, "{place}, {lost}");
    }
}

/// An error whose words the program cannot make, and a result that it cannot turn into JSON.
#[derive(Debug)]
struct NoWords;

impl fmt::Display for NoWords {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("there are no words for this")
    }
}

impl StdError for NoWords {}

impl Serialize for NoWords {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        panic!("there is no JSON for this")
    }
}

const NOT_SHOWN: &str = "it cannot be shown, because the function for it has panicked";

/// The end of the start is noted all the same, and the error is the one of the function.
#[tokio::test(start_paused = true)]
async fn r31_an_error_without_words_is_an_error() {
    for in_step in [false, true] {
        let sim = Sim::new(1);
        let program = async |p: Process, has_bug: bool| {
            let work = async |cx: Cx<SimTx>| {
                let fails = async |_| -> Result<()> {
                    match has_bug && in_step {
                        true => Err(NoWords.into()),
                        false => Ok(()),
                    }
                };
                cx.step("step").run(fails).await?;
                match has_bug {
                    true => Err(NoWords.into()),
                    false => Ok(()),
                }
            };
            p.job(Job::new("job", "1"), work).await
        };
        let a = sim.process("a");
        let error = ended(a, async |p| program(p, true).await).await;
        let error = error.expect("no panic").error();
        let place = if in_step { "step `step`" } else { "`job`" };
        let why = format!("{place} failed: {NOT_SHOWN}");
        assert_eq!(format!("{error:?}"), why);
        assert_eq!(endings(&sim), [("failed", why)]);
        let b = ended(sim.process("b"), async |p| program(p, false).await).await;
        b.expect("no panic").completed();
        assert!(sim.elapsed() < AT_ONCE);
    }
}

/// The function for the texts panics. The start ends with its own error, which has all there is to say, and the tables do not have it.
#[tokio::test(start_paused = true)]
async fn r31_a_mask_that_panics_hides_the_text_and_nothing_else() {
    let (events, sim) = (Events::new(), Sim::new(1));
    let program = async |p: Process| {
        let job = Job::new("job", "1").mask(|text| match text.contains("secret") {
            true => panic!("a bug in the mask"),
            false => text.into(),
        });
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("files").parts(async || Ok(vec![0, 1]));
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| match n {
                    0 => Err("the secret file is broken".into()),
                    n => tx.insert("files", n, "").await,
                };
                Ok(part.tx(work).await?)
            };
            Ok(parts.each(1, each).await.map(drop)?)
        };
        p.job(job, work).await
    };
    let end = ended(sim.process("a"), program).await;
    let error = end.expect("no panic").error();
    let why = "step `files`, part 0 failed: the secret file is broken";
    assert_eq!(format!("{error:?}"), why);
    assert_eq!(endings(&sim), [("failed", NOT_SHOWN.to_owned())]);
    assert_eq!(sim.keys("files"), [1]);
    assert!(events.with("secret").is_empty());
}

/// Two steps at the same time. The other one comes to its end, and it is one step that has failed and not the whole job.
#[tokio::test(start_paused = true)]
async fn r14_a_step_that_panics_does_not_cut_off_the_one_beside_it() {
    for kind in ["run", "JSON of run", "tx"] {
        let sim = Sim::new(1);
        let work = async |cx: Cx<SimTx>| {
            let broken = async {
                let step = cx.step("broken");
                match kind {
                    "run" => step.run(async |_| panics()).await,
                    "tx" => step.tx(async |_| panics()).await,
                    _ => step.run(async |_| Ok(Input(1, true))).await.map(drop),
                }
            };
            let other = cx.step("other").tx(async |tx| {
                sleep(Duration::from_secs(1)).await;
                tx.insert("rows", 1, "").await
            });
            let (broken, other) = tokio::join!(broken, other);
            other?;
            Ok(broken?)
        };
        let program = async |p: Process| p.job(Job::new("job", "1"), work).await;
        let end = ended(sim.process("a"), program).await;
        assert_eq!(end.err().as_deref(), Some("a bug"), "{kind}");
        assert_eq!(sim.keys("rows"), [1], "{kind}");
        let why = "step `broken` failed: the function panicked: a bug".to_owned();
        assert_eq!(endings(&sim), [("failed", why)], "{kind}");
    }
}

/// The work of the part is saved, and no later start comes to it. So the step returns the error, although everything in it is done, and names
/// the part once.
#[tokio::test(start_paused = true)]
async fn r14_a_panic_after_the_work_of_a_part_is_not_lost() {
    let sim = Sim::new(1);
    let program = async |p: Process, has_bug: bool| {
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("files").parts(async || Ok(vec![0, 1, 2]));
            let each = async |part: Part<SimTx>, n: i64| {
                let insert = async |tx: &mut SimTx| tx.insert("files", n, "").await;
                part.tx(insert).await?;
                bug(has_bug && n == 1);
                Ok(())
            };
            Ok(parts.each(2, each).await.map(drop)?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let end = ended(sim.process("a"), async |p| program(p, true).await).await;
    assert_eq!(end.err().as_deref(), Some("a bug"));
    let why = "step `files`, part 1 is done, but its function failed after that: the function panicked: a bug";
    assert_eq!(endings(&sim), [("failed", why.to_owned())]);
    assert_eq!(sim.keys("files").len(), 3);
    let end = ended(sim.process("b"), async |p| program(p, true).await).await;
    end.expect("no panic").completed();
}

/// The code that turns a result into JSON is no function of the job, and the engine calls it all the same. Only the part fails.
#[tokio::test(start_paused = true)]
async fn r14_a_result_whose_code_panics_does_not_stop_the_other_parts() {
    #[derive(serde::Deserialize)]
    struct NoJson;
    impl Serialize for NoJson {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            panic!("there is no JSON for this")
        }
    }
    for kind in ["run", "tx"] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let parts = cx.step("files").parts(async || Ok(vec![0, 1, 2]));
                let each = async |part: Part<SimTx>, n: i64| {
                    let step = part.step("write");
                    match (n, kind) {
                        (0, "run") => step.run(async |_| Ok(NoJson)).await.map(|_| ())?,
                        (0, _) => step.tx(async |_| Ok(NoJson)).await.map(|_| ())?,
                        (n, _) => step.tx(async |tx| tx.insert("files", n, "").await).await?,
                    }
                    Ok(())
                };
                Ok(parts.each(2, each).await.map(drop)?)
            };
            p.job(Job::new("job", "1"), work).await
        };
        let end = ended(sim.process("a"), program).await;
        assert_eq!(end.err().as_deref(), Some("there is no JSON for this"));
        assert_eq!(sim.keys("files").len(), 2, "{kind}");
        let (ending, failure) = endings(&sim).remove(0);
        assert_eq!(ending, "failed");
        assert!(
            failure.contains("part 0") || failure.contains("files[0]"),
            "{failure}"
        );
    }
}

/// A job beside the other work of a server. Whoever waits for it gets the panic, and the run says how the start has ended.
#[tokio::test]
async fn r5_a_panic_of_a_spawned_job_goes_on_after_the_end_was_noted() {
    let sim = Sim::new(1);
    let job = Job::new("job", "1").spawn(&sim.process("a"), async |cx: Cx<SimTx>| {
        let step = cx.step("step").run(async |_| {
            bug(true);
            Ok(())
        });
        Ok(step.await?)
    });
    let end = AssertUnwindSafe(job).catch_unwind().await;
    let panic = end.map(|_| ()).expect_err("it has panicked");
    assert_eq!(said(&*panic), "a bug");
    let why = "step `step` failed: the function panicked: a bug".to_owned();
    assert_eq!(endings(&sim), [("failed", why)]);
}
