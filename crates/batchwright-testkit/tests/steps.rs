//! Steps: the rules R7 to R9.

use batchwright::store::Cause;
use batchwright::{Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::pending;
use std::rc::Rc;
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);
/// Far less than a lease, or than the 10 seconds of R8.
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

/// A step that writes one row. The row says how often it was written.
async fn row(p: &Process, cx: &Cx<SimTx>, step: &str, table: &str) -> Result<()> {
    let work = async |tx: &mut SimTx| {
        p.point("called").await?;
        tx.upsert(table, 1, "").await
    };
    Ok(cx.step(step).tx(work).await?)
}

/// A step that writes the numbers 1 to 7 in chunks of 3, into the table with its name.
async fn load(p: &Process, cx: &Cx<SimTx>, step: &str) -> Result<()> {
    let numbers = cx.step(step).read(p.numbers(1..=7)).chunks(3);
    let write = async |tx: &mut SimTx, items: &[i64]| {
        if items[0] == 4 {
            p.point("second chunk").await?;
        }
        for n in items {
            tx.insert(step, *n, "").await?;
        }
        Ok(())
    };
    numbers.write(write).await?;
    Ok(())
}

/// Work that takes some time.
async fn takes(time: Duration) -> Result<()> {
    sleep(time).await;
    Ok(())
}

/// The names of the points a process came to.
fn names(p: &Process) -> Vec<&'static str> {
    p.points().iter().map(|point| point.name).collect()
}

/// The names of the steps, in the order they were begun.
fn steps(sim: &Sim) -> Vec<String> {
    sim.steps().into_iter().map(|step| step.step).collect()
}

/// A failover can take back what a process has seen already. No rule promises anything then.
fn without_failover() -> impl Iterator<Item = Fault> {
    let all = Fault::all().into_iter();
    all.filter(|fault| !matches!(fault, Fault::Failover(_)))
}

// ----- R7 -----

/// One step of every kind. The functions of the second start would return other results.
#[tokio::test(start_paused = true)]
async fn r7_a_step_that_is_done_returns_what_it_returned_before_and_calls_nothing() {
    let results = RefCell::new(vec![]);
    let kinds = async |p: &Process, cx: &Cx<SimTx>, n: i64| {
        let called = async || p.point("called").await;
        let run = async |_| called().await.map(|()| n);
        let run: i64 = cx.step("run").run(run).await?;
        let tx = async |_: &mut SimTx| called().await.map(|()| n + 1);
        let tx: i64 = cx.step("tx").tx(tx).await?;
        let write = cx.step("write").read(p.numbers(1..=n + 2));
        let write = write.write(async |_, _| called().await).await?;
        let send = cx.step("send").read(p.numbers(1..=n + 3));
        let send = send.send(Doubt::Resend, async |_, _| called().await);
        let send = send.await?;
        let parts = cx.step("parts").parts(async || {
            called().await?;
            Ok(vec![10, 20])
        });
        let each = async |part: Part<SimTx>, first: i64| {
            let numbers = part.read(p.numbers(first..first + n + 1));
            numbers.write(async |_, _| called().await).await?;
            Ok(())
        };
        let parts = parts.each(2, each).await?;
        results.borrow_mut().push((run, tx, write, send, parts));
        p.point("end").await
    };
    let sim = Sim::new(1);
    let a = sim
        .process("a")
        .on("end", 1, Fault::FailBefore(Cause::Other));
    start(&a, async |p, cx| kinds(p, cx, 1).await).await.error();
    let b = sim.process("b");
    start(&b, async |p, cx| kinds(p, cx, 2).await)
        .await
        .completed();

    let results = results.into_inner();
    let (run, tx, write, send, parts) = &results[0];
    let written = |counts: &Counts| (counts.read, counts.written);
    assert_eq!((*run, *tx, written(write)), (1, 2, (3, 3)));
    assert_eq!((written(send), written(parts)), ((4, 4), (4, 4)));
    assert_eq!(results[1], results[0]);
    // It asks what became of the steps, and that is all.
    let mut names = names(&b);
    names.retain(|name| *name != "take");
    assert_eq!(names, ["open", "beat", "end", "finish"]);
}

/// Runs a step that returns a value, in two starts. Returns what came out of it in both.
async fn kept<T>(value: impl Fn() -> T, in_tx: bool) -> (Sim, Vec<Result<T, ErrorKind>>)
where
    T: Serialize + DeserializeOwned,
{
    let sim = Sim::new(1);
    let mut results = vec![];
    for name in ["a", "b"] {
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let step = cx.step("step");
            let result = match in_tx {
                false => step.run(async |_| Ok(value())).await,
                true => {
                    let work = async |tx: &mut SimTx| {
                        tx.insert("rows", 1, "").await?;
                        Ok(value())
                    };
                    step.tx(work).await
                }
            };
            results.push(result.map_err(|error| error.kind()));
            // The next start goes on with the same run.
            Err::<(), _>("not yet".into())
        };
        start(&sim.process(name), work).await.error();
    }
    (sim, results)
}

/// The value is the same in both starts.
async fn comes_back<T>(value: T)
where
    T: Serialize + DeserializeOwned + Clone + PartialEq + Debug,
{
    for in_tx in [false, true] {
        let (sim, results) = kept(|| value.clone(), in_tx).await;
        assert_eq!(results, [Ok(value.clone()), Ok(value.clone())]);
        assert!(sim.parts()[0].done);
    }
}

#[tokio::test(start_paused = true)]
async fn r7_a_result_comes_back_exactly() {
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    enum Kind {
        None,
        Some {
            share: f32,
            names: BTreeMap<u64, String>,
        },
    }
    comes_back(()).await;
    comes_back(None::<i64>).await;
    comes_back((None::<i64>, Some(5), Some("null".to_owned()))).await;
    comes_back((u64::MAX, i64::MIN, i64::MAX)).await;
    comes_back([0.1 + 0.2, 1.0 / 3.0, -0.0, 5e-324, f64::MAX, 1e23]).await;
    let names = BTreeMap::from([(u64::MAX, "é \u{0} \" \\ \n".to_owned())]);
    comes_back(vec![Kind::None, Kind::Some { share: 0.1, names }]).await;
}

/// A step that cannot keep its result fails in the start that did its work, and is not done.
async fn is_refused<T>(value: impl Fn() -> T)
where
    T: Serialize + DeserializeOwned + Debug,
{
    for in_tx in [false, true] {
        let (sim, results) = kept(&value, in_tx).await;
        assert!(matches!(results[..], [Err(_), Err(_)]), "{results:?}");
        assert!(!sim.parts()[0].done);
        assert!(sim.keys("rows").is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn r7_a_result_that_is_not_json_is_refused() {
    // The keys of an object in JSON are texts.
    is_refused(|| BTreeMap::from([((1, 2), 3)])).await;
}

/// JSON has no NaN. If the step counted as done, no later start could get past it.
#[tokio::test(start_paused = true)]
async fn r7_a_result_that_cannot_be_read_back_is_refused() {
    is_refused(|| f64::NAN).await;
    is_refused(|| vec![1.0, f64::INFINITY]).await;
    // Its field has another name when it is read.
    #[derive(Debug, Serialize, Deserialize)]
    struct Total {
        #[serde(rename(serialize = "total"))]
        sum: i64,
    }
    is_refused(|| Total { sum: 1 }).await;
    // It wants to borrow from a text, and what comes out of the database is none.
    #[derive(Debug, Serialize)]
    struct Name(String);
    impl<'de> Deserialize<'de> for Name {
        fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
            <&str>::deserialize(from).map(|name| Name(name.into()))
        }
    }
    is_refused(|| Name("a".into())).await;
}

/// `Some(())` and `None` are the same in JSON. It is fine to refuse such a result, or to return
/// `None` in every start, but not one in the first start and the other one later.
#[tokio::test(start_paused = true)]
async fn r7_a_result_is_the_same_in_every_start() {
    for in_tx in [false, true] {
        let (_, results) = kept(|| Some(()), in_tx).await;
        assert_eq!(results[0], results[1]);
        let (_, results) = kept(|| Some(None::<i64>), in_tx).await;
        assert_eq!(results[0], results[1]);
        let (_, results) = kept(|| Some(f64::NAN), in_tx).await;
        let is_some = results.iter().map(|r| r.as_ref().map(Option::is_some));
        let is_some: Vec<_> = is_some.collect();
        assert_eq!(is_some[0], is_some[1]);
    }
}

#[tokio::test(start_paused = true)]
async fn r7_a_second_step_of_the_same_name_is_an_error() {
    let sim = Sim::new(1);
    let twice = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "same", "first").await?;
        row(p, cx, "other", "other").await?;
        row(p, cx, "same", "second").await
    };
    // Both steps are done already when the second process comes to them.
    for name in ["a", "b"] {
        let error = start(&sim.process(name), twice).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert!(error.to_string().contains("`same`"), "{error}");
        assert_eq!((sim.keys("first"), sim.keys("second")), (vec![1], vec![]));
    }
}

#[tokio::test(start_paused = true)]
async fn r7_two_steps_of_the_same_name_side_by_side_are_an_error() {
    let sim = Sim::new(1);
    let both = async |p: &Process, cx: &Cx<SimTx>| {
        let one = row(p, cx, "same", "first");
        let two = row(p, cx, "same", "second");
        let (one, two) = tokio::join!(one, two);
        one.and(two)
    };
    let error = start(&sim.process("a"), both).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert!(error.to_string().contains("`same`"), "{error}");
    // One of them did its work.
    assert_eq!(sim.keys("first").len() + sim.keys("second").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn r7_a_name_has_to_be_unique_only_inside_of_its_part() {
    let files = async |p: &Process, cx: &Cx<SimTx>, twice: bool| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, file: i64| {
            let load = async |table| {
                let load = async |tx: &mut SimTx| tx.insert(table, file, "").await;
                part.step("load").tx(load).await
            };
            load("files").await?;
            if twice {
                load("again").await?;
            }
            Ok(())
        };
        files.each(2, each).await?;
        row(p, cx, "load", "rows").await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    start(&a, async |p, cx| files(p, cx, false).await)
        .await
        .completed();
    let mut steps = steps(&sim);
    steps.sort();
    let all = ["files", "files[0] > load", "files[1] > load", "load"];
    assert_eq!(steps, all);
    assert_eq!((sim.keys("files").len(), sim.keys("rows").len()), (2, 1));

    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = start(&a, async |p, cx| files(p, cx, true).await).await;
    let error = end.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert!(sim.keys("again").is_empty());
}

/// What a part calls `load` has the full name `files[0] > load`.
#[tokio::test(start_paused = true)]
async fn r7_a_step_cannot_have_the_name_of_one_inside_of_a_part() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| row(p, cx, "files[0] > load", "rows").await;
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert_eq!(sim.keys("rows"), [0; 0]);
}

/// One part with two steps: the first one draws a number, and the second one writes it.
async fn draws(p: &Process, cx: &Cx<SimTx>, drawn: &Cell<i64>) -> Result<()> {
    let files = cx.step("files").parts(async || Ok(vec![()]));
    let each = async |part: Part<SimTx>, ()| {
        let draw = async |_| {
            drawn.set(drawn.get() + 1);
            Ok(drawn.get())
        };
        let number = part.step("draw").run(draw).await?;
        let write = async |tx: &mut SimTx| {
            p.point("writing").await?;
            tx.upsert("rows", number, "").await
        };
        Ok(part.step("write").tx(write).await?)
    };
    files.each(1, each).await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn r7_a_step_inside_of_a_part_is_done_once() {
    let sim = Sim::new(1);
    let drawn = Cell::new(0);
    let work = async |p: &Process, cx: &Cx<SimTx>| draws(p, cx, &drawn).await;
    let a = sim.process("a").on("writing", 1, Fault::DieBefore);
    assert!(start(&a, work).await.died());
    start(&sim.process("b"), work).await.completed();
    assert_eq!((drawn.get(), sim.keys("rows")), (1, vec![1]));
}

/// `b` takes the part over and dies in it, too. Then `a` gets it back, and comes to the same steps
/// for the second time in the same start.
#[tokio::test(start_paused = true)]
async fn r7_a_part_that_comes_back_to_a_process_can_use_its_names_again() {
    let sim = Sim::new(1);
    let drawn = Cell::new(0);
    let work = async |p: &Process, cx: &Cx<SimTx>| draws(p, cx, &drawn).await;
    let a = sim.process("a").on("writing", 1, Fault::FreezeBefore(50));
    let b = sim.process("b").on("writing", 1, Fault::DieBefore);
    let later = async {
        sleep(Duration::from_secs(1)).await;
        start(&b, work).await
    };
    let (a, b) = tokio::join!(start(&a, work), later);
    assert!(b.died());
    a.completed();
    let rows = sim.rows("rows");
    assert_eq!((drawn.get(), rows.len(), rows[0].writes), (1, 1, 1));
}

/// The job has put a step in a part aside and drops it later. The part was worked on once more meanwhile, so another step
/// has the name by then.
#[tokio::test(start_paused = true)]
async fn r7_a_step_that_was_left_behind_does_not_free_its_name() {
    let sim = Sim::new(1);
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let aside = RefCell::new(None);
        for is_first in [true, false] {
            let each = async |part: Part<SimTx>, _: i64| {
                let inner = async |table| {
                    let insert = async |tx: &mut SimTx| tx.insert(table, 1, "").await;
                    part.step("inner").tx(insert).await
                };
                if is_first {
                    let hang = async |_: &mut SimTx| pending::<Result<()>>().await;
                    let mut old = Box::pin(part.step("inner").tx(hang));
                    let _ = timeout(Duration::from_secs(1), &mut old).await;
                    aside.replace(Some(old));
                    return Err("no more patience".into());
                }
                inner("first").await?;
                drop(aside.take());
                Ok(inner("second").await?)
            };
            let parts = cx.step("outer").parts(async || Ok(vec![1]));
            let ended = parts.each(1, each).await;
            if !is_first {
                ended?;
            }
        }
        Ok(())
    };
    let error = start(&sim.process("a"), work).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert!(error.to_string().contains("`outer[0] > inner`"), "{error}");
    assert_eq!((sim.keys("first"), sim.keys("second")), (vec![1], vec![]));
}

/// Fails at this point the first two times it comes to it.
fn fails_twice(sim: &Sim, point: &'static str) -> Process {
    let fault = || Fault::FailBefore(Cause::Other);
    let a = sim.process("a");
    a.on(point, 1, fault()).on(point, 2, fault())
}

/// Calls something until it works, and returns how often that was.
async fn insist<T>(step: impl AsyncFn() -> Result<T>) -> i64 {
    let mut tries = 1;
    while step().await.is_err() {
        tries += 1;
    }
    tries
}

#[tokio::test(start_paused = true)]
async fn r7_a_step_that_failed_may_be_tried_again() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        Ok(insist(async || row(p, cx, "row", "rows").await).await)
    };
    let a = fails_twice(&sim, "called");
    assert_eq!(start(&a, work).await.ok().value, 3);
    assert_eq!(sim.keys("rows"), [1]);
}

#[tokio::test(start_paused = true)]
async fn r7_a_step_that_is_tried_again_goes_on_where_it_was() {
    let sim = Sim::new(1);
    let work =
        async |p: &Process, cx: &Cx<SimTx>| Ok(insist(async || load(p, cx, "load").await).await);
    let a = fails_twice(&sim, "second chunk");
    assert_eq!(start(&a, work).await.ok().value, 3);
    assert_eq!(sim.keys("load"), [1, 2, 3, 4, 5, 6, 7]);
}

/// The function that splits fails, or the second file does.
#[tokio::test(start_paused = true)]
async fn r7_a_step_with_parts_that_failed_may_be_tried_again() {
    for (point, order) in [("splitting", [1, 2, 3]), ("second file", [1, 3, 2])] {
        let sim = Sim::new(1);
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let files = async || {
                let files = cx.step("files").parts(async || {
                    p.point("splitting").await?;
                    Ok(vec![1, 2, 3])
                });
                let each = async |part: Part<SimTx>, file: i64| {
                    let work = async |tx: &mut SimTx| {
                        if file == 2 {
                            p.point("second file").await?;
                        }
                        tx.insert("files", file, "").await
                    };
                    Ok(part.tx(work).await?)
                };
                Ok(files.each(1, each).await?)
            };
            Ok(insist(files).await)
        };
        let a = fails_twice(&sim, point);
        assert_eq!(start(&a, work).await.ok().value, 3);
        assert_eq!(sim.keys("files"), order);
    }
}

/// A job that gives every step three tries, whatever the error is.
#[test]
fn r7_a_step_that_is_tried_again_is_done_once_whatever_happens() {
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            for step in ["one", "two"] {
                for tries in 1.. {
                    match load(p, cx, step).await {
                        Err(error) if tries == 3 => return Err(error),
                        Err(_) => {}
                        Ok(()) => break,
                    }
                }
            }
            Ok(())
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        for table in ["one", "two"] {
            assert_eq!(sim.keys(table), [1, 2, 3, 4, 5, 6, 7]);
        }
    });
    explorer.pairs(500).run();
}

/// Every call of the function gives another number, but only one is kept.
#[test]
fn r7_every_process_and_every_start_gets_the_one_result_that_is_kept() {
    let (last, seen) = (Cell::new(0), Rc::new(RefCell::new(vec![])));
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let draw = async |_| {
                p.point("drawing").await?;
                last.set(last.get() + 1);
                Ok(last.get())
            };
            let number: i64 = cx.step("draw").run(draw).await?;
            seen.borrow_mut().push(number);
            let write = async |tx: &mut SimTx| tx.upsert("rows", number, "").await;
            Ok(cx.step("write").tx(write).await?)
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let kept = sim.keys("rows");
        assert_eq!(sim.parts()[0].output, Some(kept[0].into()));
        let mut seen = seen.borrow().clone();
        seen.dedup();
        assert_eq!(seen, kept);
    });
    let seen = Rc::clone(&seen);
    let explorer = explorer.setup(move |_| seen.borrow_mut().clear());
    explorer
        .faults(without_failover())
        .processes(2)
        .pairs(500)
        .run();
}

#[tokio::test(start_paused = true)]
async fn r7_code_outside_of_steps_runs_at_every_start_and_in_every_process() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        calls.set(calls.get() + 1);
        row(p, cx, "row", "rows").await?;
        sleep(Duration::from_secs(1)).await;
        p.point("end").await
    };
    let a = sim.process("a").on("end", 1, Fault::DieBefore);
    start(&a, work).await;
    let b = sim
        .process("b")
        .on("end", 1, Fault::FailBefore(Cause::Other));
    start(&b, work).await;
    assert_eq!(calls.get(), 2);

    let (c, d) = (sim.process("c"), sim.process("d"));
    let (c, d) = tokio::join!(start(&c, work), start(&d, work));
    c.completed();
    d.completed();
    assert_eq!(calls.get(), 4);
    assert_eq!(sim.keys("rows"), [1]);
}

/// The job tries the step again in the same start, and now its part takes another way: it does not
/// come to the step `old` any more. If that step has begun, the part is not done without it. If it
/// was never split, the database knows nothing of it, and nothing of it was done.
#[tokio::test(start_paused = true)]
async fn r7_a_part_that_is_tried_again_needs_the_steps_that_have_begun() {
    for has_begun in [true, false] {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let tries = Cell::new(0);
            let each = async |part: Part<SimTx>, file: i64| {
                tries.set(tries.get() + 1);
                let old = part.step("old");
                match (tries.get(), has_begun) {
                    (1, true) => old.tx(async |_| Err::<(), _>("it broke".into())).await?,
                    (1, false) => {
                        let sheets = old.parts(async || Err::<Vec<i64>, _>("no sheets".into()));
                        sheets.each(1, async |_, _| Ok(())).await?;
                    }
                    _ => {}
                }
                let new = part.step("new").before("old");
                Ok(new
                    .tx(async |tx| tx.insert("files", file, "").await)
                    .await?)
            };
            let files = || cx.step("files").parts(async || Ok(vec![1]));
            files().each(1, &each).await.unwrap_err();
            files().each(1, &each).await?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(sim.keys("files"), [1]);
        assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
        assert!(error.to_string().contains("files[0] > old"), "{error}");
    }
}

/// The same if it does not even have steps any more.
#[tokio::test(start_paused = true)]
async fn r7_a_part_that_is_tried_again_cannot_do_without_steps() {
    for has_begun in [true, false] {
        let sim = Sim::new(1);
        let work = async |_: &Process, cx: &Cx<SimTx>| {
            let tries = Cell::new(0);
            let each = async |part: Part<SimTx>, file: i64| {
                tries.set(tries.get() + 1);
                if tries.get() > 1 {
                    let whole = async |tx: &mut SimTx| tx.insert("files", file, "").await;
                    return Ok(part.tx(whole).await?);
                }
                let old = part.step("old");
                if has_begun {
                    return Ok(old.tx(async |_| Err("it broke".into())).await?);
                }
                let sheets = old.parts(async || Err::<Vec<i64>, _>("no sheets".into()));
                sheets.each(1, async |_, _| Ok(())).await?;
                Ok(())
            };
            let files = || cx.step("files").parts(async || Ok(vec![1]));
            files().each(1, &each).await.unwrap_err();
            files().each(1, &each).await?;
            Ok(())
        };
        let error = start(&sim.process("a"), work).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
        assert!(error.to_string().contains("files[0] > old"), "{error}");
        assert!(sim.keys("files").is_empty() && !sim.completed());
    }
}

// ----- R8 -----

/// A process that dies in the second chunk of `load`. Its lease has run out when this returns.
async fn leaves_load_unfinished(sim: &Sim) {
    let a = sim.process("a").on("second chunk", 1, Fault::DieBefore);
    let end = start(&a, async |p, cx| load(p, cx, "load").await).await;
    assert!(end.died());
    sleep(LEASE).await;
}

/// The error of a new step that would begin over an unfinished one.
#[track_caller]
fn names_both(error: &Error, new: &str, unfinished: &str) {
    assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
    let message = error.to_string();
    for name in [new, unfinished] {
        assert!(message.contains(&format!("`{name}`")), "{message}");
    }
}

#[tokio::test(start_paused = true)]
async fn r8_a_renamed_step_stops_before_it_writes() {
    let sim = Sim::new(1);
    leaves_load_unfinished(&sim).await;
    let b = sim.process("b");
    let end = start(&b, async |p, cx| load(p, cx, "import").await).await;
    names_both(&end.error(), "import", "load");
    assert_eq!(steps(&sim), ["load"]);
    assert!(!names(&b).contains(&"page"));

    // With the old name the run goes on.
    let c = sim.process("c");
    start(&c, async |p, cx| load(p, cx, "load").await)
        .await
        .completed();
    assert_eq!(sim.keys("load"), [1, 2, 3, 4, 5, 6, 7]);
}

/// The program comes to the new step at once, and to the unfinished one some seconds later.
#[tokio::test(start_paused = true)]
async fn r8_a_new_step_waits_up_to_10_seconds_for_the_program_to_come_to_the_unfinished_one() {
    for (secs, comes) in [(9, true), (11, false)] {
        let sim = Sim::new(1);
        leaves_load_unfinished(&sim).await;
        let began = sim.elapsed();
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let old = async {
                sleep(Duration::from_secs(secs)).await;
                load(p, cx, "load").await
            };
            tokio::try_join!(row(p, cx, "new", "rows"), old)?;
            Ok(())
        };
        let end = start(&sim.process("b"), work).await;
        let took = (sim.elapsed() - began).as_secs();
        if comes {
            end.completed();
            assert_eq!(steps(&sim), ["load", "new"]);
            assert_eq!((took, sim.keys("rows")), (9, vec![1]));
        } else {
            names_both(&end.error(), "new", "load");
            assert_eq!(steps(&sim), ["load"]);
            assert_eq!(took, 10);
        }
    }
}

/// The program comes to the unfinished step at some moment of the last second, or another process does. The new step
/// only looks every now and then.
#[tokio::test(start_paused = true)]
async fn r8_a_new_step_hears_of_the_unfinished_one_until_the_10_seconds_are_over() {
    let moments = (9_000..=9_990).step_by(30);
    for (ms, is_here) in moments.flat_map(|ms| [(ms, true), (ms, false)]) {
        let sim = Sim::new(ms);
        leaves_load_unfinished(&sim).await;
        let old = async |p: &Process, cx: &Cx<SimTx>| {
            sleep(Duration::from_millis(ms)).await;
            load(p, cx, "load").await
        };
        let new = async |p: &Process, cx: &Cx<SimTx>| row(p, cx, "new", "rows").await;
        // It does not end before the other one had time to begin its new step.
        let older = async |p: &Process, cx: &Cx<SimTx>| {
            old(p, cx).await?;
            takes(Duration::from_secs(5)).await
        };
        let both = async |p: &Process, cx: &Cx<SimTx>| {
            tokio::try_join!(new(p, cx), old(p, cx))?;
            Ok(())
        };
        let (b, c) = (sim.process("b"), sim.process("c"));
        if is_here {
            start(&b, both).await.completed();
        } else {
            let (b, c) = tokio::join!(start(&b, new), start(&c, older));
            b.completed();
            c.completed();
        }
        assert_eq!(sim.keys("rows"), [1], "{ms} ms, {is_here}");
    }
}

/// The answer about the unfinished step takes so long that the 10 seconds are over when it comes. The step was done
/// after the database had looked.
#[tokio::test(start_paused = true)]
async fn r8_an_old_answer_does_not_say_that_the_other_step_is_unfinished() {
    let sim = Sim::new(1);
    leaves_load_unfinished(&sim).await;
    // It looks about five times in a second.
    let b = sim.process("b").on("unfinished", 45, Fault::FreezeAfter(5));
    let c = sim.process("c");
    let since = sim.elapsed();
    let later = async {
        sleep(Duration::from_millis(9_500)).await;
        start(&c, async |p, cx| {
            load(p, cx, "load").await?;
            // The run stays open for the other one.
            takes(Duration::from_secs(10)).await
        })
        .await
    };
    let new = async |p: &Process, cx: &Cx<SimTx>| row(p, cx, "new", "rows").await;
    let (b, c) = tokio::join!(start(&b, new), later);
    assert!(sim.elapsed() - since > Duration::from_secs(14));
    b.completed();
    c.completed();
    assert_eq!(sim.keys("rows"), [1]);
}

/// The first answer about the other step comes late, and that step had an owner until a second before it. The 10 seconds
/// begin when it has none.
#[tokio::test(start_paused = true)]
async fn r8_a_late_answer_does_not_count_the_time_when_the_other_step_had_an_owner() {
    let sim = Sim::new(1);
    let fault = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("after 11 seconds", 1, fault);
    let slow = async |p: &Process, cx: &Cx<SimTx>| {
        let work = async |_: &mut SimTx| {
            takes(Duration::from_secs(11)).await?;
            p.point("after 11 seconds").await
        };
        Ok(cx.step("load").tx(work).await?)
    };
    let b = sim
        .process("b")
        .on("unfinished", 1, Fault::FreezeBefore(11));
    let new = async |p: &Process, cx: &Cx<SimTx>| row(p, cx, "new", "rows").await;
    let c = sim.process("c");
    let quick = async |_: &Process, cx: &Cx<SimTx>| {
        cx.step("load").tx(async |_| Ok(())).await?;
        // The run stays open for the other one.
        takes(Duration::from_secs(5)).await
    };
    let b = async {
        sleep(Duration::from_secs(1)).await;
        start(&b, new).await
    };
    let c = async {
        sleep(Duration::from_secs(16)).await;
        start(&c, quick).await
    };
    let (a, b, c) = tokio::join!(start(&a, slow), b, c);
    assert_eq!(a.error().kind(), ErrorKind::Function);
    b.completed();
    c.completed();
    assert_eq!(sim.keys("rows"), [1]);
}

/// The database says once more that the step is new, and the process is frozen before it hears that. Meanwhile another
/// one does the unfinished step and the new one, and fails in the one after it, which is the unfinished one now.
#[tokio::test(start_paused = true)]
async fn r8_a_step_is_not_new_any_more_if_another_process_has_done_it_since() {
    let sim = Sim::new(1);
    leaves_load_unfinished(&sim).await;
    // After a lease the answer would not count any more.
    let b = sim.process("b").on("take", 3, Fault::FreezeAfter(20));
    let fault = Fault::FailBefore(Cause::Other);
    let c = sim.process("c").on("called", 2, fault);
    let new = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "new", "rows").await?;
        row(p, cx, "after it", "others").await
    };
    let older = async |p: &Process, cx: &Cx<SimTx>| {
        load(p, cx, "load").await?;
        new(p, cx).await
    };
    let since = sim.elapsed();
    let later = async {
        sleep(Duration::from_secs(2)).await;
        start(&c, older).await
    };
    let (b, c) = tokio::join!(start(&b, new), later);
    assert_eq!(c.error().kind(), ErrorKind::Function);
    assert!(sim.elapsed() - since > Duration::from_secs(20));
    b.completed();
    assert_eq!((sim.keys("rows"), sim.keys("others")), (vec![1], vec![1]));
}

/// It does not wait for the end of the unfinished step, only until the program has come to it.
#[tokio::test(start_paused = true)]
async fn r8_a_new_step_begins_when_the_program_has_come_to_the_unfinished_one() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        // This step fails, and the job goes on without it.
        let _ = load(p, cx, "load").await;
        row(p, cx, "report", "rows").await
    };
    let fault = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("second chunk", 1, fault);
    let error = start(&a, work).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    assert_eq!(steps(&sim), ["load", "report"]);
    assert_eq!(sim.keys("rows"), [1]);
    assert!(sim.elapsed() < AT_ONCE);
}

/// `a` works on `load`, and `b` has a newer program that begins with another step.
#[tokio::test(start_paused = true)]
async fn r8_the_10_seconds_do_not_count_while_another_process_has_the_unfinished_step() {
    // `a` needs 100 seconds, or it dies half way.
    for dies in [false, true] {
        let sim = Sim::new(1);
        let long = async |p: &Process, cx: &Cx<SimTx>| {
            let work = async |_| {
                sleep(Duration::from_secs(50)).await;
                p.point("half").await?;
                sleep(Duration::from_secs(50)).await;
                Ok(())
            };
            Ok(cx.step("long").run(work).await?)
        };
        // It does not end before `b` had time to begin its new step.
        let older = async |p: &Process, cx: &Cx<SimTx>| {
            long(p, cx).await?;
            takes(Duration::from_secs(5)).await
        };
        let newer = async |p: &Process, cx: &Cx<SimTx>| {
            row(p, cx, "new", "rows").await?;
            long(p, cx).await
        };
        let (mut a, b) = (sim.process("a"), sim.process("b"));
        if dies {
            a = a.on("half", 1, Fault::DieBefore);
        }
        let later = async {
            sleep(Duration::from_secs(1)).await;
            let end = start(&b, newer).await;
            (end, sim.elapsed().as_secs())
        };
        let (_, (b, secs)) = tokio::join!(start(&a, older), later);
        if dies {
            names_both(&b.error(), "new", "long");
            // The lease was renewed last between 20 and 50 seconds, and ran out 30 seconds later.
            assert!((60..=92).contains(&secs), "it took {secs} s");
            assert!(sim.keys("rows").is_empty());
        } else {
            b.completed();
            assert!((100..=102).contains(&secs), "it took {secs} s");
            assert_eq!(sim.keys("rows"), [1]);
        }
    }
}

/// A new step of every kind.
#[tokio::test(start_paused = true)]
async fn r8_a_step_that_was_put_in_on_purpose_begins_at_once() {
    let sim = Sim::new(1);
    leaves_load_unfinished(&sim).await;
    let began = sim.elapsed();
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let new = |name| cx.step(name).before("load");
        new("run").run(async |_| Ok(())).await?;
        new("tx")
            .tx(async |tx| tx.insert("tx", 1, "").await)
            .await?;
        let write = async |tx: &mut SimTx, _: &[i64]| tx.insert("write", 1, "").await;
        new("write").read(p.numbers([1])).write(write).await?;
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        new("send")
            .read(p.numbers([1]))
            .send(Doubt::Resend, send)
            .await?;
        let parts = new("parts").parts(async || Ok(vec![1]));
        let each = async |part: Part<SimTx>, n: i64| {
            Ok(part.tx(async |tx| tx.insert("parts", n, "").await).await?)
        };
        parts.each(1, each).await?;
        load(p, cx, "load").await
    };
    start(&sim.process("b"), work).await.completed();
    assert!(sim.elapsed() - began < AT_ONCE);
    let all = ["load", "run", "tx", "write", "send", "parts"];
    assert_eq!(steps(&sim), all);
}

/// Two steps side by side that are both unfinished. The process dies in them.
async fn leaves_two_unfinished(sim: &Sim) {
    let both = async |p: &Process, cx: &Cx<SimTx>| {
        let wait = async |_| {
            sleep(Duration::from_secs(1)).await;
            p.point("waited").await
        };
        let [one, two] = ["one", "two"].map(|name| cx.step(name).run(wait));
        tokio::try_join!(one, two)?;
        Ok(())
    };
    let a = sim.process("a").on("waited", 1, Fault::DieBefore);
    assert!(start(&a, both).await.died());
    sleep(LEASE).await;
}

#[tokio::test(start_paused = true)]
async fn r8_a_new_step_has_to_be_put_before_every_unfinished_one() {
    let sim = Sim::new(1);
    leaves_two_unfinished(&sim).await;
    let work = async |p: &Process, cx: &Cx<SimTx>, both: bool| {
        let mut new = cx.step("new").before("one");
        if both {
            new = new.before("two");
        }
        new.tx(async |tx| tx.insert("rows", 1, "").await).await?;
        row(p, cx, "one", "one").await?;
        row(p, cx, "two", "two").await
    };
    let b = sim.process("b");
    let error = start(&b, async |p, cx| work(p, cx, false).await).await;
    names_both(&error.error(), "new", "two");
    assert_eq!(steps(&sim), ["one", "two"]);

    let began = sim.elapsed();
    let c = sim.process("c");
    start(&c, async |p, cx| work(p, cx, true).await)
        .await
        .completed();
    assert!(sim.elapsed() - began < AT_ONCE);
    assert_eq!(sim.keys("rows"), [1]);
}

#[tokio::test(start_paused = true)]
async fn r8_a_step_that_the_run_knows_begins_at_once() {
    let sim = Sim::new(1);
    leaves_two_unfinished(&sim).await;
    let began = sim.elapsed();
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "two", "two").await?;
        row(p, cx, "one", "one").await
    };
    start(&sim.process("b"), work).await.completed();
    assert!(sim.elapsed() - began < AT_ONCE);
}

/// `a` has done the first step and is in the second and the third one when `b` begins.
#[tokio::test(start_paused = true)]
async fn r8_a_process_that_comes_later_is_not_held_up_by_steps_it_has_not_reached() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "one", "rows").await?;
        let wait = async |_| takes(Duration::from_secs(100)).await;
        let [two, three] = ["two", "three"].map(|name| cx.step(name).run(wait));
        tokio::try_join!(two, three)?;
        Ok(())
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(50)).await;
        start(&b, work).await
    };
    let (a, b) = tokio::join!(start(&a, work), later);
    a.completed();
    b.completed();
    assert!(sim.elapsed() < Duration::from_secs(100) + AT_ONCE * 2);
}

/// Two files with one step each. The first file has an unfinished step.
async fn leaves_a_file_unfinished(sim: &Sim) {
    let files = async |p: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        let each = async |part: Part<SimTx>, _: i64| {
            let load = part.step("load");
            Ok(load.run(async |_| p.point("loading").await).await?)
        };
        files.each(1, each).await?;
        Ok(())
    };
    let a = sim.process("a").on("loading", 1, Fault::DieBefore);
    assert!(start(&a, files).await.died());
    sleep(LEASE).await;
}

/// The second file comes first now, because the owner of the first one vanished (R13).
#[tokio::test(start_paused = true)]
async fn r8_an_unfinished_step_in_one_part_does_not_hold_up_another_part() {
    let sim = Sim::new(1);
    leaves_a_file_unfinished(&sim).await;
    let began = sim.elapsed();
    let work = async |_: &Process, cx: &Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![0]));
        let each = async |part: Part<SimTx>, file: i64| {
            let load = async |tx: &mut SimTx| tx.insert("files", file, "").await;
            Ok(part.step("load").tx(load).await?)
        };
        files.each(1, each).await?;
        Ok(())
    };
    start(&sim.process("b"), work).await.completed();
    assert!(sim.elapsed() - began < AT_ONCE);
    assert_eq!(sim.keys("files"), [2, 1]);
}

/// The names that count are those inside of the part, also for `before`.
#[tokio::test(start_paused = true)]
async fn r8_a_renamed_step_inside_of_a_part_stops_before_it_writes() {
    let sim = Sim::new(1);
    leaves_a_file_unfinished(&sim).await;
    let work = async |_: &Process, cx: &Cx<SimTx>, on_purpose: bool| {
        let files = cx.step("files").parts(async || Ok(vec![0]));
        let each = async |part: Part<SimTx>, file: i64| {
            let mut new = part.step("import");
            if on_purpose {
                new = new.before("load");
            }
            let insert = async |tx: &mut SimTx| tx.insert("files", file, "").await;
            new.tx(insert).await?;
            Ok(part.step("load").run(async |_| Ok(())).await?)
        };
        files.each(1, each).await?;
        Ok(())
    };
    let b = sim.process("b");
    let end = start(&b, async |p, cx| work(p, cx, false).await).await;
    let error = end.error();
    assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("import") && message.contains("load"),
        "{message}"
    );
    assert_eq!(sim.keys("files"), [2]);

    let c = sim.process("c");
    start(&c, async |p, cx| work(p, cx, true).await)
        .await
        .completed();
    assert_eq!(sim.keys("files"), [2, 1]);
}

/// Two steps side by side.
async fn older(p: &Process, cx: &Cx<SimTx>) -> Result<()> {
    tokio::try_join!(load(p, cx, "one"), load(p, cx, "two"))?;
    Ok(())
}

/// A process dies at one of its points, and then comes a program that begins with a new step.
#[tokio::test(start_paused = true)]
async fn r8_a_new_step_begins_if_and_only_if_no_step_is_unfinished() {
    let newer = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "new", "rows").await?;
        older(p, cx).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    start(&a, older).await.completed();
    // After the last point the run is completed.
    for point in 1..a.points().len() {
        let sim = Sim::new(1);
        let a = sim.process("a").at(point, Fault::DieAfter);
        assert!(start(&a, older).await.died());
        let mut parts = sim.parts().into_iter();
        let unfinished = parts.find(|part| !part.done);
        sleep(LEASE).await;
        let end = start(&sim.process("b"), newer).await;
        if unfinished.is_some() {
            let error = end.error();
            assert_eq!(error.kind(), ErrorKind::Changed, "point {point}: {error}");
            assert!(!steps(&sim).contains(&"new".to_owned()), "point {point}");
        } else {
            end.completed();
            assert_eq!(sim.keys("rows"), [1], "point {point}");
        }
    }
}

/// The database loses both steps while `a` works on the second one. `a` does the second one again,
/// and is killed. If it was possible to begin the second step without the first one, the run would
/// have an unfinished step now that keeps the first one from beginning.
#[tokio::test(start_paused = true)]
async fn r8_a_program_that_did_not_change_goes_on_after_a_failover() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        row(p, cx, "one", "one").await?;
        let two = async |tx: &mut SimTx| {
            p.point("in two").await?;
            tx.upsert("two", 1, "").await?;
            takes(Duration::from_secs(10)).await
        };
        Ok(cx.step("two").tx(two).await?)
    };
    let a = sim.process("a").on("in two", 1, Fault::Failover(5));
    let killer = async {
        sleep(Duration::from_secs(15)).await;
        a.kill();
    };
    tokio::join!(start(&a, work), killer);
    // The next start may fail, and then the one after it has to go on.
    start(&sim.process("b"), work).await;
    start(&sim.process("c"), work).await.completed();
    assert_eq!((sim.keys("one"), sim.keys("two")), (vec![1], vec![1]));
}

/// Every start has the same steps, so no step is one that the run has never seen while another
/// one is unfinished that the program does not come to.
#[test]
fn r8_a_program_that_did_not_change_is_never_held_up() {
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let first = async {
                row(p, cx, "one", "one").await?;
                row(p, cx, "two", "two").await
            };
            tokio::try_join!(first, row(p, cx, "three", "three"))?;
            row(p, cx, "four", "four").await
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        for table in ["one", "two", "three", "four"] {
            assert_eq!(sim.rows(table)[0].writes, 1);
        }
    });
    explorer.processes(2).pairs(500).run();
}

// ----- R9 -----

/// The row that a `.tx` writes can be written again. It says how often that was.
#[test]
fn r9_the_work_of_a_tx_happens_exactly_once() {
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            row(p, cx, "first", "rows").await?;
            let parts = cx.step("parts").parts(async || Ok(vec![2, 3]));
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    p.point("in part").await?;
                    tx.upsert("rows", n, "").await
                };
                Ok(part.tx(work).await?)
            };
            parts.each(2, each).await?;
            Ok(())
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let mut rows = sim.rows("rows");
        rows.sort_by_key(|row| row.key);
        let rows: Vec<_> = rows.iter().map(|row| (row.key, row.writes)).collect();
        assert_eq!(rows, [(1, 1), (2, 1), (3, 1)]);
    });
    explorer.processes(2).pairs(500).run();
}

#[tokio::test(start_paused = true)]
async fn r9_the_work_of_a_tx_and_the_mark_of_its_step_are_saved_together() {
    let one = async |p: &Process, cx: &Cx<SimTx>| row(p, cx, "one", "rows").await;
    for (fault, saved) in [(Fault::DieBefore, false), (Fault::DieAfter, true)] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 1, fault);
        assert!(start(&a, one).await.died());
        assert_eq!(sim.keys("rows").len(), usize::from(saved));
        assert_eq!(sim.parts()[0].done, saved);
    }
    // A failover that takes away one of them takes away the other one, too.
    let sim = Sim::new(1);
    let a = sim.process("a").on("finish", 1, Fault::DieBefore);
    assert!(start(&a, one).await.died());
    assert_eq!((sim.keys("rows").len(), sim.parts()[0].done), (1, true));
    sim.failover(1);
    assert_eq!((sim.keys("rows").len(), sim.parts()[0].done), (0, false));
}

/// What `again` was in each call of a function that did its work and then failed or died.
async fn told(fault: Fault, work: impl AsyncFn(&Process, &Cx<SimTx>) -> Result<()>) -> Vec<bool> {
    let sim = Sim::new(1);
    let a = sim.process("a").on("delivered", 1, fault);
    start(&a, &work).await;
    start(&sim.process("b"), &work).await.completed();
    sim.sent().iter().map(|sent| sent.again).collect()
}

/// It has sent something, and nobody can know whether that was before or after the error.
#[tokio::test(start_paused = true)]
async fn r9_a_run_is_told_that_an_earlier_owner_may_have_done_its_work() {
    let deliver = async |p: &Process, again| {
        p.deliver(&[1], again).await?;
        p.point("delivered").await
    };
    let step = async |p: &Process, cx: &Cx<SimTx>| {
        let step = cx.step("send");
        Ok(step.run(async |again| deliver(p, again).await).await?)
    };
    let part = async |p: &Process, cx: &Cx<SimTx>| {
        let parts = cx.step("parts").parts(async || Ok(vec![()]));
        let each = async |part: Part<SimTx>, ()| {
            Ok(part.run(async |again| deliver(p, again).await).await?)
        };
        parts.each(1, each).await?;
        Ok(())
    };
    let fails = || Fault::FailBefore(Cause::Other);
    assert_eq!(told(Fault::DieBefore, step).await, [false, true]);
    assert_eq!(told(fails(), step).await, [false, true]);
    assert_eq!(told(Fault::DieBefore, part).await, [false, true]);
    assert_eq!(told(fails(), part).await, [false, true]);
}

/// The engine calls it again by itself (R19).
#[tokio::test(start_paused = true)]
async fn r9_a_run_that_is_called_again_after_a_passing_error_is_told_so() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let send = async |again| {
            p.deliver(&[1], again).await?;
            p.point("delivered").await
        };
        Ok(cx.step("send").run(send).await?)
    };
    let lost = Fault::FailBefore(Cause::Passing);
    let a = sim.process("a").on("delivered", 1, lost);
    start(&a, work).await.completed();
    let again: Vec<_> = sim.sent().iter().map(|sent| sent.again).collect();
    assert_eq!(again, [false, true]);
}

#[tokio::test(start_paused = true)]
async fn r9_a_run_that_fails_and_is_tried_again_in_the_same_start_is_told_so() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let send = async |again| {
            p.deliver(&[1], again).await?;
            p.point("delivered").await
        };
        Ok(insist(async || Ok(cx.step("send").run(send).await?)).await)
    };
    let a = fails_twice(&sim, "delivered");
    assert_eq!(start(&a, work).await.ok().value, 3);
    let again: Vec<_> = sim.sent().iter().map(|sent| sent.again).collect();
    assert_eq!(again, [false, true, true]);
}

/// Nobody had taken the step when the first process died.
#[tokio::test(start_paused = true)]
async fn r9_a_run_that_nobody_has_begun_is_not_told_so() {
    let sim = Sim::new(1);
    let work = async |p: &Process, cx: &Cx<SimTx>| {
        let step = cx.step("send");
        let send = async |again| p.deliver(&[1], again).await;
        Ok(step.run(send).await?)
    };
    let a = sim.process("a").on("split", 1, Fault::DieAfter);
    assert!(start(&a, work).await.died());
    start(&sim.process("b"), work).await.completed();
    let sent: Vec<_> = sim.sent().iter().map(|sent| sent.again).collect();
    assert_eq!(sent, [false]);
}

/// Only the first owner has no earlier one. When it was frozen, its call can come after others.
#[test]
fn r9_a_run_happens_at_least_once_and_only_the_first_owner_is_not_told_so() {
    let program = async |p: Process| {
        let work = async |p: &Process, cx: &Cx<SimTx>| {
            let send = async |again| p.deliver(&[1], again).await;
            cx.step("send").run(send).await?;
            row(p, cx, "after", "rows").await
        };
        job(p, work).await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let (again, first): (Vec<_>, Vec<_>) = sim.sent().into_iter().partition(|sent| sent.again);
        assert!(first.len() <= 1 && first.len() + again.len() >= 1);
    });
    explorer
        .faults(without_failover())
        .processes(2)
        .pairs(500)
        .run();
}
