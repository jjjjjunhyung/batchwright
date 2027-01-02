//! Runs, from one start to the next: the rules R1 to R6 and R29 to R31.

use batchwright::store::{Cause, Store, TAKEN_OUT};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, Step};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::time::Duration;
use tokio::time::sleep;

/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);
/// Far less than a lease. A start that takes longer has waited for one.
const AT_ONCE: Duration = Duration::from_secs(2);

async fn insert_all(tx: &mut SimTx, table: &str, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert(table, *n, "").await?;
    }
    Ok(())
}

/// A step that writes the numbers 1 to 7 in chunks of 3.
async fn load(p: &Process, cx: &Cx<SimTx>, table: &str) -> Result<()> {
    let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
    numbers
        .write(async |tx, items| {
            insert_all(tx, table, items).await?;
            p.point("written").await
        })
        .await?;
    Ok(())
}

async fn import(p: Process) -> Result<Report<()>, Error> {
    import_into(p, "orders").await
}

async fn import_into(p: Process, table: &str) -> Result<Report<()>, Error> {
    let job = Job::new("import", "1").params(&table);
    p.job(job, async |cx| load(&p, &cx, table).await).await
}

/// The states of the runs, in the order they were made.
fn states(sim: &Sim) -> Vec<&'static str> {
    sim.runs().iter().map(|run| run.state).collect()
}

/// How the starts ended, in the order they began.
fn endings(sim: &Sim) -> Vec<Option<&'static str>> {
    sim.starts().iter().map(|start| start.ending).collect()
}

/// An error with everything that caused it.
fn whole(error: &Error) -> String {
    let mut causes = std::iter::successors(Some(error as &dyn StdError), |e| (*e).source());
    let first = causes.next().map(ToString::to_string).unwrap_or_default();
    causes.fold(first, |text, cause| format!("{text}: {cause}"))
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

/// A job with every kind of step.
async fn everything(p: Process) -> Result<Report<i64>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let day = async |_| {
            p.point("day").await?;
            Ok(20)
        };
        let day: i64 = cx.step("day").run(day).await?;

        let write = async |name: &'static str| {
            let numbers = cx.step(name).read(p.numbers(1..=4)).chunks(2);
            let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, name, items).await;
            numbers.write(write).await
        };
        tokio::try_join!(write("left"), write("right"))?;

        let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
        files
            .each(2, async |part, file: i64| {
                let rows = part.step("load").read(p.numbers(file * 10..file * 10 + 2));
                rows.chunks(1)
                    .write(async |tx, items| insert_all(tx, "files", items).await)
                    .await?;
                let sum = part.step("sum");
                sum.tx(async |tx| tx.insert("sums", file, "").await).await?;
                Ok(())
            })
            .await?;

        let mails = cx.step("mails").read(p.numbers(1..=3)).chunks(2);
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        mails.send(Doubt::Resend, send).await?;
        cx.step("end")
            .tx(async |tx| tx.insert("end", day, "").await)
            .await?;
        Ok(day + 1)
    };
    let report = p.job(Job::new("everything", "1"), work).await?;
    assert_eq!(report.value, 21);
    Ok(report)
}

fn is_everything_done_once(sim: &Sim) {
    let sorted = |table| {
        let mut keys = sim.keys(table);
        keys.sort();
        keys
    };
    assert_eq!(
        (sorted("left"), sorted("right")),
        (vec![1, 2, 3, 4], vec![1, 2, 3, 4])
    );
    assert_eq!(sorted("files"), [10, 11, 20, 21, 30, 31]);
    assert_eq!((sorted("sums"), sorted("end")), (vec![1, 2, 3], vec![20]));
    for n in 1..=3 {
        assert!(sim.sent().iter().any(|sent| sent.item == n));
    }
}

// ----- R1 -----

#[tokio::test(start_paused = true)]
async fn r1_another_key_or_another_name_is_another_run() {
    for (name, key) in [("import", "2"), ("export", "1")] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 2, Fault::DieBefore);
        assert!(a.start(import).await.died());
        let died = sim.elapsed();

        let other = async |p: Process| {
            let job = Job::new(name, key);
            p.job(job, async |cx| load(&p, &cx, "others").await).await
        };
        sim.process("b").start(other).await.completed();
        assert!(sim.elapsed() - died < AT_ONCE);
        assert_eq!(sim.keys("others"), [1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(sim.keys("orders"), [1, 2, 3]);
        assert_eq!(states(&sim), ["open", "completed"]);
        assert_eq!((&*sim.runs()[1].job, &*sim.runs()[1].key), (name, key));
    }
}

#[tokio::test(start_paused = true)]
async fn r1_names_and_keys_have_1_to_200_bytes_without_control_characters() {
    let good = [
        "a",
        " ",
        "a/b 'c' \"d\" > e",
        &"a".repeat(200),
        &"é".repeat(100),
    ];
    let bad = [
        "",
        &"a".repeat(201),
        &"é".repeat(101),
        "a\nb",
        "a\0",
        "\u{7f}",
        "\u{85}",
    ];
    for text in good.into_iter().chain(bad) {
        for (name, key) in [(text, "1"), ("import", text)] {
            let sim = Sim::new(1);
            let called = Cell::new(false);
            let program = async |p: Process| {
                let work = async |_| {
                    called.set(true);
                    Ok(())
                };
                p.job(Job::new(name, key), work).await
            };
            let end = sim.process("a").start(program).await;
            if good.contains(&text) {
                end.completed();
                assert_eq!((&*sim.runs()[0].job, &*sim.runs()[0].key), (name, key));
            } else {
                assert_eq!(end.error().kind(), ErrorKind::Misuse, "{text:?}");
                assert!(sim.runs().is_empty(), "{text:?}");
                assert!(!called.get(), "{text:?}");
            }
        }
    }
}

// ----- R2 -----

#[tokio::test(start_paused = true)]
async fn r2_a_start_carries_the_run_on() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(import).await.died());
    let report = sim.process("b").start(import).await.ok();
    assert!(!report.already_completed);
    let rows = sim.rows("orders");
    let rows: Vec<_> = rows.iter().map(|row| (row.key, &*row.process)).collect();
    let [a, b] = ["a", "b"];
    let expected = [(1, a), (2, a), (3, a), (4, b), (5, b), (6, b), (7, b)];
    assert_eq!(rows, expected);
    assert_eq!(states(&sim), ["completed"]);
}

/// What was on its way out may be sent again. Everything else has its effect once.
#[test]
fn r2_a_run_is_carried_on_wherever_it_was_killed() {
    let explorer = Explorer::new(everything, |sim: &Sim, _: &Case| {
        is_everything_done_once(sim);
    });
    let kills = [Fault::DieBefore, Fault::DieAfter];
    explorer.faults(kills).pairs(500).run();
}

#[tokio::test(start_paused = true)]
async fn r2_a_start_joins_the_processes_that_work_on_the_run() {
    let files = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2, 3, 4]));
            files
                .each(1, async |part, file: i64| {
                    let work = async |tx: &mut SimTx| {
                        sleep(Duration::from_secs(1)).await;
                        tx.insert("files", file, "").await
                    };
                    Ok(part.tx(work).await?)
                })
                .await?;
            Ok(4)
        };
        p.job(Job::new("files", "1"), work).await
    };
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let (a, b) = tokio::join!(a.start(files), b.start(files));
    for report in [a.ok(), b.ok()] {
        assert_eq!((report.value, report.already_completed), (4, false));
    }
    let mut by: Vec<_> = sim.rows("files").into_iter().map(|r| r.process).collect();
    by.sort();
    assert_eq!(by, ["a", "a", "b", "b"]);
    assert_eq!(states(&sim), ["completed"]);
    assert_eq!(endings(&sim), [Some("completed"), Some("completed")]);
}

/// A program that would end the run with this number, and that has a step.
async fn returns(p: Process, value: i64) -> Result<Report<i64>, Error> {
    let work = async |cx: Cx<SimTx>| {
        p.point("called").await?;
        let step = cx.step("step");
        step.tx(async |tx| tx.insert("rows", value, "").await)
            .await?;
        Ok(value)
    };
    p.job(Job::new("returns", "1"), work).await
}

#[tokio::test(start_paused = true)]
async fn r2_a_start_of_a_completed_run_does_nothing_and_returns_its_value() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let first = a.start(async |p| returns(p, 5).await).await.ok();
    assert_eq!((first.value, first.already_completed), (5, false));

    let commits = sim.commits();
    let b = sim.process("b");
    let second = b.start(async |p| returns(p, 6).await).await.ok();
    assert_eq!((second.value, second.already_completed), (5, true));
    let steps: Vec<_> = second
        .steps
        .iter()
        .map(|step| (&*step.name, step.done))
        .collect();
    assert_eq!(steps, [("step", true)]);
    assert_eq!(names(&b), ["open", "steps"]);
    assert_eq!(sim.commits(), commits);
    assert_eq!(sim.starts().len(), 1);
}

/// A start fails if the run cannot keep the value it would end with, and the run is not completed.
async fn is_no_value<T: Serialize + DeserializeOwned>(value: T) {
    let sim = Sim::new(1);
    let program = async |p: Process| p.job(Job::new("ends", "1"), async |_| Ok(value)).await;
    sim.process("a").start(program).await.error();
    assert_eq!(states(&sim), ["open"]);
    assert_eq!(endings(&sim), [Some("failed")]);
}

/// The keys of an object in JSON are texts.
#[tokio::test(start_paused = true)]
async fn r2_a_value_that_is_not_json_is_refused() {
    is_no_value(BTreeMap::from([((1, 2), 3)])).await;
}

/// JSON has no NaN. If the run counted as completed, every later start would fail.
#[tokio::test(start_paused = true)]
async fn r2_a_value_that_cannot_be_read_back_is_refused() {
    is_no_value(f64::NAN).await;
}

// ----- R3 -----

/// Reads a file that is among the parameters.
async fn import_file(p: Process, params: impl Serialize) -> Result<Report<()>, Error> {
    let job = Job::new("import", "1").params(&params);
    p.job(job, async |cx| load(&p, &cx, "orders").await).await
}

#[tokio::test(start_paused = true)]
async fn r3_a_start_with_other_parameters_is_refused_before_any_step() {
    let (file, none) = (json!({"file": "a.csv", "limit": 100}), json!(null));
    let pairs = [
        (&file, &json!({"file": "b.csv", "limit": 100})),
        (&file, &json!({"file": "a.csv", "limit": 100, "all": true})),
        (&file, &json!({"file": "a.csv"})),
        (&file, &none),
        (&none, &file),
    ];
    for ((first, other), finished) in pairs.into_iter().flat_map(|p| [(p, false), (p, true)]) {
        let sim = Sim::new(1);
        let mut a = sim.process("a");
        if !finished {
            a = a.on("commit", 2, Fault::DieBefore);
        }
        a.start(async |p| import_file(p, first).await).await;
        assert_eq!(sim.runs()[0].params.as_ref(), Some(first));
        let rows = sim.keys("orders");

        let b = sim.process("b");
        let error = b.start(async |p| import_file(p, other).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
        let message = error.to_string();
        assert!(message.contains(&first.to_string()), "{message}");
        assert!(message.contains(&other.to_string()), "{message}");
        for step in ["split", "take", "begin", "written"] {
            assert!(!names(&b).contains(&step));
        }
        assert_eq!(sim.keys("orders"), rows);
        assert_eq!(sim.runs()[0].params.as_ref(), Some(first));

        // The right parameters are still welcome.
        let c = sim.process("c");
        c.start(async |p| import_file(p, first).await)
            .await
            .completed();
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
    }
}

#[tokio::test(start_paused = true)]
async fn r3_the_same_parameters_are_recognized() {
    #[derive(Serialize)]
    struct Before {
        file: &'static str,
        share: f64,
        most: u64,
    }
    /// The same values in another order.
    #[derive(Serialize)]
    struct After {
        most: u64,
        share: f64,
        file: &'static str,
    }
    let (file, share, most) = ("a.csv", 0.1 + 0.2, u64::MAX);
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    let before = Before { file, share, most };
    let end = a.start(async |p| import_file(p, before).await).await;
    assert!(end.died());
    let after = After { most, share, file };
    let b = sim.process("b");
    b.start(async |p| import_file(p, after).await)
        .await
        .completed();
}

#[tokio::test(start_paused = true)]
async fn r3_parameters_that_cannot_be_kept_are_refused() {
    async fn is_refused(params: impl Serialize) {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let end = a.start(async |p| import_file(p, params).await).await;
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert!(sim.runs().is_empty());
    }
    // The keys of an object in JSON are texts.
    is_refused(BTreeMap::from([((1, 2), "a")])).await;
    // This can be written, and nobody could read it back.
    let deep = (0..200).fold(json!(null), |inner, _| json!([inner]));
    is_refused(deep).await;
    // JSON has no such numbers. A start with another one would pass for the same.
    #[derive(Serialize)]
    struct Limits {
        most: Option<f32>,
    }
    is_refused(f64::INFINITY).await;
    is_refused(BTreeMap::from([("share", f64::NAN)])).await;
    let most = Some(f32::NEG_INFINITY);
    is_refused(Limits { most }).await;
}

// ----- R4 -----

/// A job that goes on when its first step failed, and says that all is well.
async fn swallows(p: Process) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let bad = cx.step("bad");
        let _ = bad.tx(async |_| Err::<(), _>("it broke".into())).await;
        let good = cx.step("good");
        good.tx(async |tx| tx.insert("rows", 1, "").await).await?;
        Ok(())
    };
    p.job(Job::new("swallows", "1"), work).await
}

#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_the_job_swallows_the_error_of_a_step() {
    let sim = Sim::new(1);
    let error = sim.process("a").start(swallows).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    let message = error.to_string();
    assert!(message.contains("`bad`"), "{message}");
    assert!(!message.contains("`good`"), "{message}");
    assert_eq!(
        (states(&sim), endings(&sim)),
        (vec!["open"], vec![Some("failed")])
    );
    assert_eq!(sim.runs()[0].value, None);
    assert_eq!(sim.keys("rows"), [1]);
}

#[test]
fn r4_a_run_is_never_completed_while_a_step_of_it_fails() {
    let explorer = Explorer::new(swallows, |sim: &Sim, _: &Case| {
        assert_eq!(states(sim), ["open"]);
        assert_eq!(sim.keys("rows"), [1]);
    });
    explorer.fails().pairs(500).run();
}

#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_the_job_takes_another_branch() {
    let sim = Sim::new(1);
    // Two steps are left unfinished.
    let both = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let [one, two] = ["one", "two"].map(|name| cx.step(name));
            let wait = async |_| {
                sleep(Duration::from_secs(1)).await;
                p.point("waited").await
            };
            tokio::try_join!(one.run(wait), two.run(wait))?;
            Ok(())
        };
        p.job(Job::new("branches", "1"), work).await
    };
    let a = sim.process("a").on("waited", 1, Fault::DieBefore);
    assert!(a.start(both).await.died());

    let none = async |p: Process| p.job(Job::new("branches", "1"), async |_| Ok(())).await;
    let error = sim.process("b").start(none).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("`one`") && message.contains("`two`"),
        "{message}"
    );
    assert_eq!(states(&sim), ["open"]);

    sim.process("c").start(both).await.completed();
    assert_eq!(states(&sim), ["completed"]);
}

#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_a_step_was_renamed() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(import).await.died());

    // The new name says that it comes before the old one, but the old one never comes.
    let renamed = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let step = cx.step("import").before("load");
            step.tx(async |tx| tx.insert("others", 1, "").await).await?;
            Ok(())
        };
        p.job(Job::new("import", "1").params(&"orders"), work).await
    };
    let error = sim.process("b").start(renamed).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    assert!(error.to_string().contains("`load`"), "{error}");
    assert_eq!(states(&sim), ["open"]);
}

#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_the_job_dropped_a_step_half_way() {
    let sim = Sim::new(1);
    let hurried = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let slow = cx.step("slow").tx(async |_| takes(LEASE).await);
            tokio::select! {
                done = slow => done?,
                () = sleep(Duration::from_secs(1)) => {}
            }
            Ok(())
        };
        p.job(Job::new("hurried", "1"), work).await
    };
    let error = sim.process("a").start(hurried).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    assert!(error.to_string().contains("`slow`"), "{error}");
    assert_eq!(states(&sim), ["open"]);
}

#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_a_part_swallows_the_error_of_a_step_in_it() {
    let sim = Sim::new(1);
    let files = async |p: Process, works: bool| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2]));
            files
                .each(1, async |part, file: i64| {
                    let load = part.step("load");
                    let load = load.tx(async |tx| match file {
                        2 if !works => Err("it broke")?,
                        _ => tx.insert("files", file, "").await,
                    });
                    let _ = load.await;
                    Ok(())
                })
                .await?;
            Ok(())
        };
        p.job(Job::new("files", "1"), work).await
    };
    let a = sim.process("a");
    let error = a.start(async |p| files(p, false).await).await.error();
    assert!(error.to_string().contains("files[1] > load"), "{error}");
    assert_eq!(states(&sim), ["open"]);

    // The part is not done either, or no later start would come to its step again.
    let b = sim.process("b");
    b.start(async |p| files(p, true).await).await.completed();
    assert_eq!(sim.keys("files"), [1, 2]);
    assert_eq!(states(&sim), ["completed"]);
}

/// The step has begun although nothing can be done with it.
#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_the_job_swallows_a_setting_that_is_refused() {
    let load = async |p: Process, chunks: usize| {
        let work = async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(p.numbers(1..=3)).chunks(chunks);
            let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "rows", items).await;
            let _ = numbers.write(write).await;
            Ok(())
        };
        p.job(Job::new("load", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = a.start(async |p| load(p, 0).await).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    assert!(error.to_string().contains("`load`"), "{error}");
    assert_eq!(states(&sim), ["open"]);
    let b = sim.process("b");
    b.start(async |p| load(p, 2).await).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3]);
}

/// The step has no row yet when its split fails, so the database does not know about it.
#[tokio::test(start_paused = true)]
async fn r4_a_run_is_not_completed_when_the_job_swallows_the_error_of_a_split() {
    let files = async |p: Process, there: bool| {
        let work = async |cx: Cx<SimTx>| {
            let split = async || match there {
                true => Ok(vec![1, 2]),
                false => Err("no such folder")?,
            };
            let files = cx.step("files").parts(split);
            let _ = files
                .each(1, async |part, file: i64| {
                    Ok(part
                        .tx(async |tx| tx.insert("files", file, "").await)
                        .await?)
                })
                .await;
            Ok(())
        };
        p.job(Job::new("files", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = a.start(async |p| files(p, false).await).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished, "{error}");
    assert!(error.to_string().contains("`files`"), "{error}");
    let b = sim.process("b");
    b.start(async |p| files(p, true).await).await.completed();
    assert_eq!(sim.keys("files"), [1, 2]);
}

// ----- R5 -----

#[tokio::test(start_paused = true)]
async fn r5_a_run_is_open_until_it_is_completed_and_each_start_says_how_it_ended() {
    let sim = Sim::new(1);
    let faults = [
        ("fails", Fault::FailBefore(Cause::Other)),
        ("stops", Fault::Stop),
        ("dies", Fault::DieBefore),
    ];
    for (name, fault) in faults {
        let process = sim.process(name).on("written", 1, fault);
        process.start(import).await;
        assert_eq!(states(&sim), ["open"], "{name}");
    }
    sim.process("completes").start(import).await.completed();
    assert_eq!(states(&sim), ["completed"]);

    let [failed, stopped] = [Some("failed"), Some("stopped")];
    assert_eq!(endings(&sim), [failed, stopped, None, Some("completed")]);
    let starts = sim.starts();
    let failure = starts[0].failure.clone().expect("it failed");
    assert!(
        failure.contains("`load`") && failure.contains("the call failed"),
        "{failure}"
    );
    assert!(starts[1..].iter().all(|start| start.failure.is_none()));
    let ended = starts.iter().map(|start| start.ended_at.is_some());
    assert_eq!(ended.collect::<Vec<_>>(), [true, true, false, true]);
}

/// The run was begun, but the answer was lost, and then the start is asked to stop. It must not look
/// as if it had vanished.
#[tokio::test(start_paused = true)]
async fn r5_a_start_that_never_heard_of_its_run_has_an_ending() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("open", 1, Fault::HangAfter);
    let error = stopped_after(&a, 5000, import).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!(endings(&sim), [Some("stopped")]);
}

#[tokio::test(start_paused = true)]
async fn r5_the_next_start_carries_on_what_failed() {
    let sim = Sim::new(1);
    let a = sim
        .process("a")
        .on("written", 2, Fault::FailBefore(Cause::Other));
    assert_eq!(a.start(import).await.error().kind(), ErrorKind::Function);
    let failed = sim.elapsed();
    sim.process("b").start(import).await.completed();
    assert!(sim.elapsed() - failed < AT_ONCE);
    let by: Vec<_> = sim.rows("orders").into_iter().map(|r| r.process).collect();
    assert_eq!(by, ["a", "a", "a", "b", "b", "b", "b"]);
}

/// Before it comes to its step, it owns nothing.
#[tokio::test(start_paused = true)]
async fn r5_a_start_is_seen_as_long_as_its_process_lives() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            takes(LEASE * 5).await?;
            let step = cx.step("long");
            Ok(step.run(async |_| takes(LEASE * 5).await).await?)
        };
        p.job(Job::new("long", "1"), work).await
    };
    let a = sim.process("a");
    let killer = async {
        for minutes in 1..=4 {
            sleep(Duration::from_secs(60)).await;
            let unseen = sim.elapsed() - sim.starts()[0].seen_at;
            assert!(
                unseen < LEASE,
                "not seen for {unseen:?} after {minutes} min"
            );
        }
        a.kill();
        let killed = sim.elapsed();
        sleep(LEASE * 10).await;
        assert!(sim.starts()[0].seen_at <= killed);
    };
    let (end, ()) = tokio::join!(a.start(program), killer);
    assert!(end.died());
}

/// Runs the import in `a`. When it comes to the point with this number, it is frozen for some
/// time, and `act` takes place.
async fn meanwhile(sim: &Sim, point: usize, secs: u64, act: impl AsyncFnOnce()) -> End<Report<()>> {
    let a = sim.process("a").at(point, Fault::FreezeBefore(secs));
    let act = async {
        while a.points().len() < point {
            sleep(Duration::from_millis(1)).await;
        }
        act().await;
    };
    tokio::join!(a.start(import), act).0
}

/// How many points the import has when nothing happens.
async fn points() -> usize {
    let p = Sim::new(1).process("p");
    p.start(import).await.completed();
    p.points().len()
}

#[tokio::test(start_paused = true)]
async fn r5_the_owners_of_an_abandoned_run_cannot_save_anything() {
    // The run is made at the first point.
    for point in 2..=points().await {
        let sim = Sim::new(1);
        let mut rows = vec![];
        let end = meanwhile(&sim, point, 5, async || {
            sim.abandon("import", "1").await.unwrap();
            rows = sim.keys("orders");
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Abandoned, "{point}: {error}");
        assert_eq!(sim.keys("orders"), rows, "{point}");
        assert_eq!(states(&sim), ["abandoned"], "{point}");
    }
}

#[tokio::test(start_paused = true)]
async fn r5_a_start_whose_run_was_abandoned_says_that_it_failed() {
    for point in 2..=points().await {
        let sim = Sim::new(1);
        let abandon = async || sim.abandon("import", "1").await.unwrap();
        meanwhile(&sim, point, 5, abandon).await.error();
        assert_eq!(endings(&sim), [Some("failed")], "{point}");
    }
}

#[tokio::test(start_paused = true)]
async fn r5_every_later_start_of_an_abandoned_run_is_refused() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(import).await.died());
    sim.abandon("import", "1").await.unwrap();
    let commits = sim.commits();
    for name in ["b", "c"] {
        let process = sim.process(name);
        let error = process.start(import).await.error();
        assert_eq!(error.kind(), ErrorKind::Abandoned, "{error}");
        assert_eq!(names(&process), ["open"]);
    }
    assert_eq!(sim.commits(), commits);
}

#[tokio::test(start_paused = true)]
async fn r5_again_begins_the_run_anew_as_its_next_round() {
    for first in ["completed", "abandoned"] {
        let sim = Sim::new(1);
        let mut a = sim.process("a");
        if first == "abandoned" {
            a = a.on("commit", 2, Fault::DieBefore);
        }
        a.start(import).await;
        let rows = sim.rows("orders");
        if first == "abandoned" {
            sim.abandon("import", "1").await.unwrap();
        }
        sim.again("import", "1").await.unwrap();

        // It begins at the beginning, also with other parameters.
        let b = sim.process("b");
        let report = b.start(async |p| import_into(p, "others").await).await.ok();
        assert!(!report.already_completed);
        assert_eq!(sim.keys("others"), [1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(sim.rows("orders"), rows);
        assert_eq!(states(&sim), [first, "completed"]);
        let rounds = sim.runs().into_iter().map(|run| (run.round, run.params));
        let [orders, others] = ["orders", "others"].map(|table| Some(table.into()));
        assert_eq!(rounds.collect::<Vec<_>>(), [(1, orders), (2, others)]);
    }
}

/// The next round begins and ends while `a` is frozen in the earlier one.
#[tokio::test(start_paused = true)]
async fn r5_a_process_of_an_abandoned_round_does_not_touch_the_next_one() {
    for point in 2..=points().await {
        let sim = Sim::new(1);
        let b = sim.process("b");
        let end = meanwhile(&sim, point, 5, async || {
            sim.abandon("import", "1").await.unwrap();
            sim.again("import", "1").await.unwrap();
            b.start(async |p| import_into(p, "others").await)
                .await
                .completed();
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Abandoned, "{point}: {error}");
        assert_eq!(states(&sim), ["abandoned", "completed"], "{point}");
        let by = |table| sim.rows(table).into_iter().map(|r| r.process);
        assert!(by("orders").all(|by| by == "a"), "{point}");
        assert_eq!(by("others").collect::<Vec<_>>(), ["b"; 7], "{point}");
    }
}

// ----- R6 -----

#[tokio::test(start_paused = true)]
async fn r6_a_start_refuses_tables_that_are_missing_older_or_newer() {
    for version in [None, Some(1), Some(3)] {
        let sim = Sim::new(1);
        sim.set_version(version);
        // The second start shows that the first one did not repair anything.
        for name in ["a", "b"] {
            let process = sim.process(name);
            let error = process.start(import).await.error();
            assert_eq!(error.kind(), ErrorKind::Tables, "{error}");
            assert_eq!(names(&process), ["open"]);
        }
        assert!(sim.runs().is_empty() && sim.starts().is_empty());
    }
}

// ----- R29 -----

/// Asks a process to stop after some time.
async fn stop_after(p: &Process, millis: u64) {
    sleep(Duration::from_millis(millis)).await;
    p.stop();
}

/// Runs a program that is asked to stop after some time, and returns the error it ends with.
async fn stopped_after(
    p: &Process,
    millis: u64,
    program: impl AsyncFnOnce(Process) -> Result<Report<()>, Error>,
) -> Error {
    let (end, ()) = tokio::join!(p.start(program), stop_after(p, millis));
    end.error()
}

/// Nobody has a part.
fn all_given_back(sim: &Sim) -> bool {
    sim.leases().iter().all(|lease| lease.owner == 0)
}

#[tokio::test(start_paused = true)]
async fn r29_a_start_that_is_asked_to_stop_finishes_its_chunk_and_gives_its_part_back() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("begin", 2, Fault::Stop);
    let error = a.start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!(endings(&sim), [Some("stopped")]);
    assert_eq!(states(&sim), ["open"]);
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6]);
    assert!(all_given_back(&sim));
}

/// Two steps side by side. They need this many seconds for each of their two chunks.
async fn beside(p: Process, secs: [u64; 2]) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let write = async |name: &'static str, secs| {
            let numbers = cx.step(name).read(p.numbers(1..=4)).chunks(2);
            let write = async |tx: &mut SimTx, items: &[i64]| {
                insert_all(tx, name, items).await?;
                takes(Duration::from_secs(secs)).await
            };
            numbers.write(write).await
        };
        tokio::try_join!(write("one", secs[0]), write("two", secs[1]))?;
        Ok(())
    };
    let job = Job::new("beside", "1").lease(Duration::from_secs(10));
    p.job(job, work).await
}

/// `try_join!` drops the second step as soon as the first one returns its error.
#[tokio::test(start_paused = true)]
async fn r29_the_chunks_of_the_steps_beside_it_are_finished() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = stopped_after(&a, 500, async |p| beside(p, [1, 5]).await).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!((sim.keys("one"), sim.keys("two")), (vec![1, 2], vec![1, 2]));
    assert!(all_given_back(&sim));
}

/// The lease is 10 seconds. Whoever asked for the stop does not wait for ever, and the parts have
/// to be given back before that.
#[tokio::test(start_paused = true)]
async fn r29_the_steps_beside_it_are_waited_for_for_half_a_lease_and_no_longer() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = stopped_after(&a, 500, async |p| beside(p, [1, 100]).await).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    let secs = sim.elapsed().as_secs_f64();
    assert!((6.0..6.5).contains(&secs), "it took {secs} s");
    assert_eq!(sim.keys("one"), [1, 2]);
    assert!(sim.keys("two").is_empty());
    assert!(all_given_back(&sim));
}

#[tokio::test(start_paused = true)]
async fn r29_the_chunks_of_the_other_parts_are_finished() {
    let files = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 8, 3]));
            files
                .each(2, async |part, secs: i64| {
                    let numbers = part.read(p.numbers(secs * 10..secs * 10 + 4)).chunks(2);
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        insert_all(tx, "files", items).await?;
                        takes(Duration::from_secs(secs.unsigned_abs())).await
                    };
                    numbers.write(write).await?;
                    Ok(())
                })
                .await?;
            Ok(())
        };
        p.job(Job::new("files", "1"), work).await
    };
    let sim = Sim::new(1);
    let error = stopped_after(&sim.process("a"), 500, files).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!(sim.keys("files"), [10, 11, 80, 81]);
    let taken: Vec<_> = sim.leases().iter().map(|l| (l.owner, l.taken)).collect();
    assert_eq!(taken, [(0, 1), (0, 1), (0, 0)]);
}

/// Two steps, one after the other. The job does not care for the error of either.
async fn careless(p: Process) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let _ = load(&p, &cx, "orders").await;
        let next = cx.step("next");
        let _ = next.tx(async |tx| tx.insert("next", 1, "").await).await;
        Ok(())
    };
    p.job(Job::new("careless", "1"), work).await
}

/// The stop comes in the first chunk of the first step, or in the last one.
#[tokio::test(start_paused = true)]
async fn r29_no_step_begins_after_a_stop_and_the_job_cannot_hide_it() {
    for (chunk, rows) in [(1, 3), (3, 7)] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("written", chunk, Fault::Stop);
        let error = a.start(careless).await.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
        assert_eq!(endings(&sim), [Some("stopped")]);
        let begun: Vec<_> = sim.steps().into_iter().map(|step| step.step).collect();
        assert_eq!(begun, ["load"]);
        assert_eq!(sim.keys("orders").len(), rows);

        sim.process("b").start(careless).await.completed();
        assert_eq!(sim.keys("orders").len(), 7);
        assert_eq!(sim.keys("next"), [1]);
    }
}

/// The same inside of a part. If the part counted as done, no start would come to `next` again.
#[tokio::test(start_paused = true)]
async fn r29_a_part_is_not_done_when_a_step_in_it_did_not_begin() {
    let files = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1]));
            files
                .each(1, async |part, file: i64| {
                    let load = async |tx: &mut SimTx| {
                        p.point("loading").await?;
                        tx.insert("files", file, "").await
                    };
                    let _ = part.step("load").tx(load).await;
                    let next = part.step("next");
                    let _ = next.tx(async |tx| tx.insert("next", file, "").await).await;
                    Ok(())
                })
                .await?;
            Ok(())
        };
        p.job(Job::new("files", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a").on("loading", 1, Fault::Stop);
    let error = a.start(files).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!((sim.keys("files"), sim.keys("next")), (vec![1], vec![]));
    sim.process("b").start(files).await.completed();
    assert_eq!((sim.keys("files"), sim.keys("next")), (vec![1], vec![1]));
}

#[tokio::test(start_paused = true)]
async fn r29_a_job_with_an_error_of_its_own_ends_as_stopped() {
    let wraps = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let loaded = load(&p, &cx, "orders").await;
            Ok(loaded.map_err(|error| format!("cannot load: {error}"))?)
        };
        p.job(Job::new("wraps", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a").on("written", 1, Fault::Stop);
    let error = a.start(wraps).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!(endings(&sim), [Some("stopped")]);
}

/// The function of an item looks whether to stop, or has a step that does not begin any more. This says
/// nothing about the item, although bad ones may be set aside.
#[tokio::test(start_paused = true)]
async fn r29_an_item_whose_function_ended_early_is_not_set_aside() {
    let resize = async |p: Process, own_steps: bool, wrapped: bool| {
        let work = async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            let numbers = numbers.max_rejects(7).map(async |n| {
                let done = if own_steps {
                    let step = cx.step(format!("resize {n}")).before("load");
                    step.run(async |_| takes(Duration::from_secs(1)).await)
                        .await
                } else {
                    sleep(Duration::from_secs(1)).await;
                    match cx.stopping() {
                        true => Err(Error::new(ErrorKind::Stopped, "asked to stop")),
                        false => Ok(()),
                    }
                };
                match done {
                    Err(e) if wrapped => Err(std::io::Error::other(e).into()),
                    done => Ok(done.map(|()| n)?),
                }
            });
            let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "orders", items).await;
            numbers.write(write).await?;
            Ok(())
        };
        p.job(Job::new("resize", "1"), work).await
    };
    for (own_steps, wrapped) in [(false, false), (false, true), (true, false), (true, true)] {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let program = async |p| resize(p, own_steps, wrapped).await;
        let error = stopped_after(&a, 4500, program).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
        assert_eq!(endings(&sim), [Some("stopped")]);
        // The wish comes while 5 is worked on. A step that has begun is done.
        let there = if own_steps { 5 } else { 4 };
        assert_eq!(sim.keys("orders"), (1..=there).collect::<Vec<_>>());
        sim.process("b").start(program).await.completed();
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
        assert!(sim.rejects().is_empty());
    }
}

/// The function of an item was told to stop, and says so in words of its own. This makes the start fail,
/// but no item is to blame.
#[tokio::test(start_paused = true)]
async fn r29_no_item_is_to_blame_after_its_function_was_told_to_stop() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            let numbers = numbers.max_rejects(7).map(async |n| {
                sleep(Duration::from_secs(1)).await;
                match cx.stopping() {
                    true => Err("there is no time left".into()),
                    false => Ok(n),
                }
            });
            let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "orders", items).await;
            numbers.write(write).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let sim = Sim::new(1);
    let error = stopped_after(&sim.process("a"), 4500, program).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert!(whole(&error).contains("there is no time left"), "{error:?}");
    sim.process("b").start(program).await.completed();
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
    assert!(sim.rejects().is_empty());
}

/// Writes the numbers 1 to 7 in chunks of 3. This takes a second for each of them, and if the start was
/// asked to stop by then, the writer ends with an error that looks like one about the data. The database
/// refuses the number `bad`.
async fn slow_import(p: Process, calls: &Cell<i32>, bad: i64) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let numbers = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            calls.set(calls.get() + 1);
            for n in items {
                sleep(Duration::from_secs(1)).await;
                if *n == bad || cx.stopping() {
                    tx.fail(Cause::Data).await?;
                }
                tx.insert("orders", *n, "").await?;
            }
            Ok(())
        };
        numbers.max_rejects(7).write(write).await?;
        Ok(())
    };
    p.job(Job::new("job", "1"), work).await
}

/// The same for a writer. Nobody looks for a bad item after that, so it is not called again.
#[tokio::test(start_paused = true)]
async fn r29_no_item_is_to_blame_after_the_writer_was_told_to_stop() {
    // In the first chunk, and in the second one.
    for (millis, chunks) in [(1500, 0), (4500, 1)] {
        let (sim, calls) = (Sim::new(1), Cell::new(0));
        let program = async |p: Process| slow_import(p, &calls, 0).await;
        let error = stopped_after(&sim.process("a"), millis, program).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
        let text = whole(&error);
        assert!(text.contains("the statement failed (Data)"), "{text}");
        assert_eq!(calls.get(), chunks + 1);
        assert_eq!(sim.keys("orders").len() as i32, chunks * 3);
        assert!(sim.rejects().is_empty());
        sim.process("b").start(program).await.completed();
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
        assert!(sim.rejects().is_empty());
    }
}

/// The database has refused 2, and the engine is looking for the item to blame when the stop comes. Then
/// the writer fails for every other one as well.
#[tokio::test(start_paused = true)]
async fn r29_no_item_is_to_blame_if_the_stop_comes_while_the_bad_one_is_looked_for() {
    let mut still_looking = 0;
    for millis in (1500..11_000).step_by(1000) {
        let (sim, calls) = (Sim::new(1), Cell::new(0));
        let program = async |p: Process| slow_import(p, &calls, 2).await;
        let error = stopped_after(&sim.process("a"), millis, program).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{millis}: {error}");
        still_looking += i32::from(calls.get() > 1 && !sim.keys("orders").contains(&3));
        sim.process("b").start(program).await.completed();
        assert_eq!(sim.keys("orders"), [1, 3, 4, 5, 6, 7], "{millis}");
        let rejects = sim.rejects().into_iter().map(|reject| reject.position);
        assert_eq!(rejects.collect::<Vec<_>>(), [2], "{millis}");
    }
    assert!(still_looking > 1, "{still_looking}");
}

/// The stop comes in the last chunk, after the last step, or in a job that has no steps.
#[tokio::test(start_paused = true)]
async fn r29_a_job_that_was_done_anyway_is_completed() {
    let program = async |p: Process, steps: bool| {
        let work = async |cx: Cx<SimTx>| {
            if steps {
                load(&p, &cx, "orders").await?;
            }
            p.point("last").await?;
            Ok(5)
        };
        p.job(Job::new("done", "1"), work).await
    };
    for (steps, name, nth) in [(true, "written", 3), (true, "last", 1), (false, "last", 1)] {
        let sim = Sim::new(1);
        let a = sim.process("a").on(name, nth, Fault::Stop);
        let report = a.start(async |p| program(p, steps).await).await.ok();
        assert_eq!(report.value, 5);
        assert_eq!(endings(&sim), [Some("completed")]);
        assert_eq!(states(&sim), ["completed"]);
    }
}

/// The stop comes while the last parts are worked on. After that nothing is left of the step, and it is the last
/// one of the job.
#[tokio::test(start_paused = true)]
async fn r29_a_split_step_whose_last_part_is_done_anyway_is_done() {
    for (at_once, nth) in [(1, 3), (2, 3), (3, 3), (2, 2)] {
        let sim = Sim::new(1);
        let files = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![1, 2, 3]));
                let each = async |part: Part<SimTx>, file: i64| {
                    let write = async |tx: &mut SimTx| {
                        p.point("writing").await?;
                        takes(Duration::from_millis(100)).await?;
                        tx.insert("files", file, "").await
                    };
                    Ok(part.tx(write).await?)
                };
                files.each(at_once, each).await?;
                Ok(5)
            };
            p.job(Job::new("files", "1"), work).await
        };
        let a = sim.process("a").on("writing", nth, Fault::Stop);
        let end = a.start(files).await;
        if at_once == 2 && nth == 2 {
            // Nobody has begun the third one yet.
            assert_eq!(end.error().kind(), ErrorKind::Stopped);
            assert_eq!(endings(&sim), [Some("stopped")]);
            assert_eq!(sim.keys("files").len(), 2);
            continue;
        }
        assert_eq!(end.ok().value, 5, "{at_once} {nth}");
        assert_eq!(endings(&sim), [Some("completed")]);
        assert_eq!(states(&sim), ["completed"]);
        assert_eq!(sim.keys("files").len(), 3);
    }
}

/// The database takes its time to say that nothing is left. It has as long for this as the steps have to come to the
/// end of their chunks, which is half a lease. The last part can end later than that, because nobody interrupts a
/// function. Then it has a tenth of a lease.
#[tokio::test(start_paused = true)]
async fn r29_a_slow_answer_does_not_hide_that_a_split_step_is_done() {
    for (works, answers, in_time) in [
        (0, 10, true),
        (0, 20, false),
        (13, 1, true),
        (13, 4, false),
        (20, 2, true),
        (20, 4, false),
    ] {
        let sim = Sim::new(1);
        let files = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![1]));
                let write = async |tx: &mut SimTx| {
                    p.point("writing").await?;
                    takes(Duration::from_secs(works)).await?;
                    tx.insert("files", 1, "").await
                };
                let each = async |part: Part<SimTx>, _: i64| Ok(part.tx(write).await?);
                files.each(1, each).await?;
                Ok(5)
            };
            p.job(Job::new("files", "1"), work).await
        };
        let a = sim.process("a").on("writing", 1, Fault::Stop);
        let a = a.on("done", 1, Fault::FreezeBefore(answers));
        let end = a.start(files).await;
        let what = format!("the part ends {works} s after the stop, the answer takes {answers} s");
        assert_eq!(sim.keys("files"), [1], "{what}");
        match in_time {
            true => assert_eq!(end.ok().value, 5, "{what}"),
            false => assert_eq!(end.error().kind(), ErrorKind::Stopped, "{what}"),
        }
    }
}

/// The database loses the end of a split step, and another process splits it into more parts. There is one that the
/// first process has not heard of when it looks whether anything is left. It has something else to finish then, and
/// the part must not wait for that.
#[tokio::test(start_paused = true)]
async fn r29_a_start_that_looks_for_the_end_of_a_split_step_keeps_no_new_part() {
    let sim = Sim::new(1);
    let job = async |p: &Process, parts: i64, first: u64, long: u64| {
        let work = async |cx: Cx<SimTx>| {
            let since = tokio::time::Instant::now();
            let files = async {
                let files = cx.step("files").parts(async || Ok((1..=parts).collect()));
                let each = async |part: Part<SimTx>, file: i64| {
                    let write = async |tx: &mut SimTx| {
                        // The other step has begun by then.
                        takes(Duration::from_millis(100)).await?;
                        p.point("writing").await?;
                        takes(Duration::from_secs(if file == 1 { first } else { 0 })).await?;
                        tx.insert("files", file, "").await
                    };
                    Ok(part.tx(write).await?)
                };
                files.each(1, each).await?;
                Ok::<_, Error>(since.elapsed().as_secs())
            };
            let other = cx.step("other");
            let other = other.tx(async |_| takes(Duration::from_secs(long)).await);
            Ok(tokio::try_join!(files, other)?.0)
        };
        p.job(Job::new("files", "1"), work).await
    };
    let a = sim.process("a").on("writing", 1, Fault::Stop);
    let a = a.on("done", 1, Fault::FreezeBefore(2));
    // Both splits, both takes and the save of the only part.
    let b = sim.process("b").on("open", 1, Fault::Failover(5));
    let later = async {
        sleep(Duration::from_secs(1)).await;
        b.start(async |p| job(&p, 2, 3, 0).await).await
    };
    let (a, b) = tokio::join!(a.start(async |p| job(&p, 1, 0, 10).await), later);
    assert_eq!(a.error().kind(), ErrorKind::Stopped);
    assert_eq!(
        b.ok().value,
        3,
        "it had to wait for the end of the first one"
    );
    assert_eq!(sim.keys("files"), [1, 2]);
}

/// A step ends because the answer to `take` was lost. Nobody knows of the part then, and its start goes on with something
/// else for 20 seconds.
#[tokio::test(start_paused = true)]
async fn r29_a_part_is_given_back_if_the_step_never_heard_of_it() {
    let sim = Sim::new(1);
    let job = async |p: &Process, long: u64| {
        let work = async |cx: Cx<SimTx>| {
            let since = tokio::time::Instant::now();
            let insert = async |tx: &mut SimTx| tx.insert("files", 1, "").await;
            let _ = cx.step("files").tx(insert).await;
            let took = since.elapsed().as_secs();
            let other = async |_: &mut SimTx| takes(Duration::from_secs(long)).await;
            cx.step("other").tx(other).await?;
            Ok(took)
        };
        p.job(Job::new("files", "1"), work).await
    };
    // The second one splits the step before that.
    let a = sim
        .process("a")
        .on("take", 2, Fault::FailAfter(Cause::Other));
    let later = async {
        sleep(Duration::from_secs(1)).await;
        sim.process("b").start(async |p| job(&p, 0).await).await
    };
    let (a, b) = tokio::join!(a.start(async |p| job(&p, 20).await), later);
    a.completed();
    assert_eq!(b.ok().value, 0, "it had to wait for the part");
    assert_eq!(sim.keys("files"), [1]);
}

#[tokio::test(start_paused = true)]
async fn r29_nothing_begins_when_the_stop_comes_before_the_first_step() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    a.stop();
    let error = a.start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert!(sim.steps().is_empty());
    assert_eq!(endings(&sim), [Some("stopped")]);
    sim.process("b").start(import).await.completed();
}

/// The database is away when the start begins, and it tries again and again.
#[tokio::test(start_paused = true)]
async fn r29_a_start_that_cannot_reach_the_database_stops_at_once() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("open", 1, Fault::Outage(100));
    let error = stopped_after(&a, 50_000, import).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert!(sim.elapsed() < Duration::from_secs(50) + AT_ONCE);
    assert!(sim.runs().is_empty());
}

/// The second file is broken, and the stop comes when the first one is being loaded.
#[tokio::test(start_paused = true)]
async fn r29_a_stop_does_not_hide_that_a_part_failed() {
    let files = async |p: Process, works: bool| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2]));
            let each = async |part: Part<SimTx>, file: i64| {
                if file == 2 && !works {
                    return Err("the second file is broken".into());
                }
                let numbers = part.read(p.numbers(file * 10..file * 10 + 4)).chunks(1);
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    sleep(Duration::from_secs(1)).await;
                    insert_all(tx, "files", items).await
                };
                numbers.write(write).await?;
                Ok(())
            };
            files.each(2, each).await?;
            Ok(())
        };
        p.job(Job::new("files", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = stopped_after(&a, 1500, async |p| files(p, false).await).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    let text = whole(&error);
    assert!(text.contains("the second file is broken"), "{text}");
    assert_eq!(endings(&sim), [Some("stopped")]);
    let b = sim.process("b");
    b.start(async |p| files(p, true).await).await.completed();
    assert_eq!(sim.keys("files").len(), 8);
}

/// The step beside it fails after the stop. With `try_join!` the job never hears of its error.
#[tokio::test(start_paused = true)]
async fn r29_a_stop_does_not_hide_that_a_step_beside_it_failed() {
    for tries in [false, true] {
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let write = async |tx: &mut SimTx, items: &[i64]| {
                    takes(Duration::from_secs(1)).await?;
                    insert_all(tx, "orders", items).await
                };
                let load = cx.step("load").read(p.numbers(1..=7)).chunks(1);
                let load = load.write(write);
                let fails = cx.step("fails").tx(async |_| {
                    sleep(Duration::from_secs(4)).await;
                    Err::<(), _>("there is no account 17".into())
                });
                if tries {
                    tokio::try_join!(load, fails)?;
                } else {
                    let (load, fails) = tokio::join!(load, fails);
                    load?;
                    fails?;
                }
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let sim = Sim::new(1);
        let error = stopped_after(&sim.process("a"), 1500, program).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
        let text = whole(&error);
        assert_eq!(text.matches("no account 17").count(), 1, "{text}");
        assert_eq!(sim.starts()[0].failure.as_deref(), Some(&*text));
    }
}

/// The file is loaded and is about to be moved away, which nobody else would do any more. It takes 5
/// seconds.
#[tokio::test(start_paused = true)]
async fn r29_a_stop_waits_for_what_comes_after_the_work_of_a_part() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let write = async |tx: &mut SimTx, items: &[i64]| {
                takes(Duration::from_secs(1)).await?;
                insert_all(tx, "orders", items).await
            };
            let load = cx.step("load").read(p.numbers(1..=7)).chunks(1);
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                part.tx(async |tx| tx.insert("files", file, "").await)
                    .await?;
                takes(Duration::from_secs(5)).await?;
                p.deliver(&[file], false).await?;
                Ok(())
            };
            tokio::try_join!(load.write(write), files.each(1, each))?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let sim = Sim::new(1);
    let error = stopped_after(&sim.process("a"), 2000, program).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert_eq!((sim.sent().len(), sim.keys("orders")), (1, vec![1, 2]));
}

/// The function sees the wish to stop itself, after the work of its part. Nobody does the rest.
#[tokio::test(start_paused = true)]
async fn r29_a_function_that_stops_after_the_work_of_its_part_is_named() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |part: Part<SimTx>, file: i64| {
                part.tx(async |tx| tx.insert("files", file, "").await)
                    .await?;
                takes(Duration::from_secs(5)).await?;
                match cx.stopping() {
                    true => Err(Error::new(ErrorKind::Stopped, "asked to stop").into()),
                    false => Ok(()),
                }
            };
            files.each(1, each).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let sim = Sim::new(1);
    let error = stopped_after(&sim.process("a"), 2000, program).await;
    assert_eq!(error.kind(), ErrorKind::Stopped);
    let rest = "step `files`, part 0 is done, but its function failed after that: asked to stop";
    let text = format!("the start was asked to stop: {rest}");
    assert_eq!(whole(&error), text);
    assert_eq!(sim.starts()[0].failure.as_deref(), Some(&*text));
}

/// The wish to stop comes while the database hands out the part.
#[tokio::test(start_paused = true)]
async fn r29_no_function_is_called_after_the_wish_to_stop() {
    for kind in ["run", "tx", "part", "write", "send"] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let step = cx.step("step");
                match kind {
                    "run" => step.run(async |_| p.point("called").await).await?,
                    "tx" => step.tx(async |_| p.point("called").await).await?,
                    "part" => {
                        let each = async |_: Part<SimTx>, _: i64| p.point("called").await;
                        let parts = step.parts(async || Ok(vec![1]));
                        parts.each(1, each).await?;
                    }
                    "write" => {
                        let write = async |_: &mut SimTx, _: &[i64]| p.point("called").await;
                        step.read(p.numbers(1..=4)).write(write).await?;
                    }
                    _ => {
                        let send = async |_: &[i64], _| p.point("called").await;
                        let numbers = step.read(p.numbers(1..=4));
                        numbers.send(Doubt::Resend, send).await?;
                    }
                }
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let a = sim.process("a").on("take", 2, Fault::Stop);
        let error = a.start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{kind}: {error}");
        assert!(!names(&a).contains(&"called"), "{kind}");
        assert!(all_given_back(&sim), "{kind}");
    }
}

/// A long step, and a file with a sheet in it, which stops at once, one level after the other. The lease
/// is 30 seconds.
#[tokio::test(start_paused = true)]
async fn r29_all_steps_together_wait_for_half_a_lease() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let long = cx.step("long").run(async |_| takes(LEASE * 10).await);
            let files = cx.step("files").parts(async || Ok(vec![1]));
            let each = async |file: Part<SimTx>, _: i64| {
                let sheets = file.step("sheets").parts(async || Ok(vec![1]));
                let each = async |sheet: Part<SimTx>, _: i64| {
                    let load = sheet.step("load").read(p.numbers(1..=100)).chunks(1);
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        takes(Duration::from_millis(100)).await?;
                        insert_all(tx, "orders", items).await
                    };
                    load.write(write).await?;
                    Ok(())
                };
                sheets.each(1, each).await?;
                Ok(())
            };
            tokio::try_join!(long, files.each(1, each))?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let sim = Sim::new(1);
    let error = stopped_after(&sim.process("a"), 2000, program).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    let took = sim.elapsed() - Duration::from_secs(2);
    assert!(took < LEASE / 2 + AT_ONCE, "it took {took:?}");
    assert!(all_given_back(&sim));
}

/// The function ends early for a reason of its own and is called again. Nobody asked to stop.
#[tokio::test(start_paused = true)]
async fn r29_a_start_in_which_everything_is_done_was_not_stopped() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let step = async |early: bool| {
                let work = async |tx: &mut SimTx| match early {
                    true => Err(Error::new(ErrorKind::Stopped, "not now").into()),
                    false => tx.insert("orders", 1, "").await,
                };
                cx.step("step").tx(work).await
            };
            let error = step(true).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Stopped);
            step(false).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(program).await.completed();
}

/// The database is away for longer than anybody waits, and then the start is asked to stop. Nothing is
/// lost if the end of the start is not noted.
#[tokio::test(start_paused = true)]
async fn r29_a_start_without_a_database_ends_within_half_a_lease() {
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let write = async |tx: &mut SimTx, items: &[i64]| {
                takes(Duration::from_secs(1)).await?;
                insert_all(tx, "orders", items).await
            };
            let numbers = cx.step("load").read(p.numbers(1..=100)).chunks(1);
            numbers.write(write).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let stop = async {
        sleep(Duration::from_secs(10)).await;
        sim.outage(600);
        a.stop();
    };
    let (end, ()) = tokio::join!(a.start(program), stop);
    assert_eq!(end.error().kind(), ErrorKind::Stopped);
    let took = sim.elapsed() - Duration::from_secs(10);
    // The last chunk, the part that is given back, and the end of the start.
    assert!(took < Duration::from_secs(20), "it took {took:?}");
}

/// The database takes the calls at the end of the start and never answers them. A program that is asked
/// to end may not have more time than that.
#[tokio::test(start_paused = true)]
async fn r29_a_start_whose_last_calls_have_no_answer_ends_within_half_a_lease() {
    // Asked during the first chunk, or while the end of a job is noted that is done.
    for (last, is_done) in [("release", false), ("finish", false), ("finish", true)] {
        for fault in [Fault::HangBefore, Fault::HangAfter] {
            let sim = Sim::new(1);
            let what = format!("{last}, {is_done}, {fault}");
            let mut a = sim.process("a").on(last, 1, fault);
            if !is_done {
                a = a.on("commit", 1, Fault::Stop);
            }
            let late = async {
                sleep(Duration::from_secs(1)).await;
                a.stop();
            };
            let (end, ()) = tokio::join!(a.start(import), late);
            let took = sim.elapsed();
            assert!(
                took < LEASE / 2 + Duration::from_secs(2),
                "{what}: {took:?}"
            );
            if is_done {
                end.completed();
            } else {
                let error = end.error();
                assert_eq!(error.kind(), ErrorKind::Stopped, "{what}: {error}");
            }
            assert!(all_given_back(&sim), "{what}");
            assert!(sim.starts()[0].ending.is_some(), "{what}");
            sim.process("b").start(import).await.completed();
            assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7], "{what}");
        }
    }
}

/// The stop comes while the start waits for the answer. It does not know then that it has the part.
#[tokio::test(start_paused = true)]
async fn r29_a_part_is_given_back_although_the_answer_to_its_take_was_lost() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("take", 2, Fault::HangAfter);
    let error = stopped_after(&a, 10_000, import).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert!(all_given_back(&sim));
}

/// `a` works on the only part for a long time, and `b` waits for it.
#[tokio::test(start_paused = true)]
async fn r29_a_start_that_waits_for_another_process_stops_at_once() {
    let long = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let long = async |_| takes(LEASE * 10).await;
            Ok(cx.step("long").run(long).await?)
        };
        p.job(Job::new("long", "1"), work).await
    };
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let waiting = async {
        sleep(Duration::from_secs(1)).await;
        let error = stopped_after(&b, 100_000, long).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
        assert!(sim.elapsed() < Duration::from_secs(101) + AT_ONCE);
    };
    let (a, ()) = tokio::join!(a.start(long), waiting);
    a.completed();
    assert_eq!(endings(&sim), [Some("completed"), Some("stopped")]);
}

/// `a` is asked to stop, and `b`, which waits for its part, goes on.
#[tokio::test(start_paused = true)]
async fn r29_another_process_takes_the_part_without_waiting_for_the_lease() {
    let slow = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(p.numbers(1..=9)).chunks(3);
            let write = async |tx: &mut SimTx, items: &[i64]| {
                insert_all(tx, "orders", items).await?;
                takes(Duration::from_secs(1)).await
            };
            numbers.write(write).await?;
            Ok(())
        };
        p.job(Job::new("slow", "1"), work).await
    };
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_millis(100)).await;
        b.start(slow).await
    };
    let (error, b) = tokio::join!(stopped_after(&a, 1500, slow), later);
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    b.completed();
    assert!(sim.elapsed() < LEASE / 2);
    let by: Vec<_> = sim.rows("orders").into_iter().map(|r| r.process).collect();
    assert_eq!(by, ["a", "a", "a", "a", "a", "a", "b", "b", "b"]);
}

#[tokio::test(start_paused = true)]
async fn r29_a_function_that_works_for_long_is_told_and_its_step_is_done() {
    let long = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let count = async |_| {
                p.point("called").await?;
                let mut minutes = 0;
                while !cx.stopping() {
                    sleep(Duration::from_secs(60)).await;
                    minutes += 1;
                }
                Ok(minutes)
            };
            let minutes: i64 = cx.step("count").run(count).await?;
            let next = cx.step("next");
            next.tx(async |tx| tx.insert("next", minutes, "").await)
                .await?;
            Ok(())
        };
        p.job(Job::new("long", "1"), work).await
    };
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = stopped_after(&a, 600_000 - 1000, long).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    let b = sim.process("b");
    b.start(long).await.completed();
    assert_eq!(sim.keys("next"), [10]);
    assert!(!names(&b).contains(&"called"));
}

/// An old step is not finished, and a new one waits for the program to come to it (R8).
#[tokio::test(start_paused = true)]
async fn r29_a_step_that_waits_for_an_unfinished_one_stops_at_once() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(a.start(import).await.died());
    sleep(LEASE).await;
    let began = sim.elapsed();
    let renamed = async |p: Process| {
        let work = async |cx: Cx<SimTx>| Ok(cx.step("new").run(async |_| Ok(())).await?);
        p.job(Job::new("import", "1").params(&"orders"), work).await
    };
    let error = stopped_after(&sim.process("b"), 3000, renamed).await;
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    assert!(sim.elapsed() - began < Duration::from_secs(3) + AT_ONCE);
}

/// Nobody has to wait for a lease after a stop, and nothing is sent twice.
fn explore_stops(processes: usize) {
    let explorer = Explorer::new(everything, |sim: &Sim, _: &Case| {
        is_everything_done_once(sim);
        let sent: Vec<_> = sim.sent().iter().map(|s| (s.item, s.again)).collect();
        assert_eq!(sent, [(1, false), (2, false), (3, false)]);
        assert!(sim.elapsed() < LEASE / 2, "it took {:?}", sim.elapsed());
    });
    explorer
        .faults([Fault::Stop])
        .pairs(500)
        .processes(processes)
        .run();
}

#[test]
fn r29_the_next_start_goes_on_at_once_wherever_the_stop_comes() {
    explore_stops(1);
}

#[test]
fn r29_another_process_goes_on_at_once_wherever_the_stop_comes() {
    explore_stops(2);
}

// ----- R30 -----

/// Writes or sends the numbers 1 to 5 with these settings. Every call is a row of `calls`: a
/// number for the call, and the items it had.
async fn with_settings(
    p: Process,
    sends: bool,
    chunks: usize,
    at_once: usize,
) -> Result<Report<(u64, u64)>, Error> {
    let (busy, most, calls) = (Cell::new(0), Cell::new(0), Cell::new(0));
    let work = async |cx: Cx<SimTx>| {
        let double = async |n: i64| {
            busy.set(busy.get() + 1);
            most.set(most.get().max(busy.get()));
            sleep(Duration::from_secs(1)).await;
            busy.set(busy.get() - 1);
            Ok(n * 2)
        };
        let numbers = cx.step("load").read(p.numbers(1..=5));
        let numbers = numbers.chunks(chunks).at_once(at_once).map(double);
        let note = async |tx: &mut SimTx, items: &[i64]| {
            calls.set(calls.get() + 1);
            tx.insert("calls", calls.get(), format!("{items:?}")).await
        };
        let counts = match sends {
            false => numbers.write(note).await?,
            true => {
                let send = async |_: &[i64], _| Ok(());
                let then = async |tx: &mut SimTx, items: &[i64], _: Option<&()>| {
                    note(tx, items).await //
                };
                numbers.send_then(Doubt::Resend, send, then).await?
            }
        };
        cx.step("most")
            .tx(async |tx| tx.insert("most", most.get(), "").await)
            .await?;
        Ok((counts.read, counts.written))
    };
    p.job(Job::new("settings", "1"), work).await
}

#[tokio::test(start_paused = true)]
async fn r30_chunks_and_at_once_are_followed_before_write_and_before_send() {
    let all = "[2, 4, 6, 8, 10]";
    let cases = [
        // Items in a chunk, functions at the same time, the calls, and the most that ran.
        (1, 1, vec!["[2]", "[4]", "[6]", "[8]", "[10]"], 1),
        (2, 1, vec!["[2, 4]", "[6, 8]", "[10]"], 1),
        (5, 3, vec![all], 3),
        (1000, 1000, vec![all], 5),
        (usize::MAX, usize::MAX, vec![all], 5),
    ];
    for (sends, (chunks, at_once, calls, most)) in [false, true]
        .into_iter()
        .flat_map(|sends| cases.clone().map(|case| (sends, case)))
    {
        let sim = Sim::new(1);
        let program = async |p| with_settings(p, sends, chunks, at_once).await;
        let counts = sim.process("a").start(program).await.ok().value;
        assert_eq!(counts, (5, 5));
        let rows: Vec<_> = sim.rows("calls").into_iter().map(|row| row.value).collect();
        assert_eq!(rows, calls, "chunks({chunks})");
        assert_eq!(
            sim.keys("most"),
            [most],
            "chunks({chunks}).at_once({at_once})"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn r30_chunks_and_at_once_of_zero_are_refused_before_write_and_before_send() {
    for (sends, chunks, at_once) in [(false, 0, 1), (true, 0, 1), (false, 1, 0), (true, 1, 0)] {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let program = async |p| with_settings(p, sends, chunks, at_once).await;
        let error = a.start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert!(sim.keys("calls").is_empty());

        // A program that is right goes on.
        let b = sim.process("b");
        b.start(async |p| with_settings(p, sends, 5, 1).await)
            .await
            .completed();
        assert_eq!(sim.keys("calls"), [1]);
    }
}

/// Without any try no function would be called, and where there is no function for an item it would mean nothing.
#[tokio::test(start_paused = true)]
async fn r30_tries_are_followed_or_refused() {
    for (way, tries, works, is_fine) in [
        ("write", 0, true, false),
        ("write", 1, true, true),
        ("write", 1, false, false),
        ("write each", 1, false, false),
        ("send", 1, false, false),
        ("send", 1, true, true),
        ("send each", 0, false, false),
        ("send each", 1, false, true),
    ] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let numbers = cx.step("load").read(p.numbers(1..=3)).tries(tries);
                match (way, works) {
                    ("write", true) => {
                        let numbers = numbers.map(async |n| Ok(n));
                        numbers.write(async |_, _| Ok(())).await
                    }
                    ("write", false) => numbers.write(async |_, _| Ok(())).await,
                    ("write each", _) => {
                        let write = async |_: &mut SimTx, items: &[i64]| {
                            Ok(items.iter().map(|_| Ok(())).collect())
                        };
                        numbers.write_each(write).await
                    }
                    ("send", true) => {
                        let numbers = numbers.map(async |n| Ok(n));
                        numbers.send(Doubt::Record, async |_, _| Ok(())).await
                    }
                    ("send", false) => numbers.send(Doubt::Record, async |_, _| Ok(())).await,
                    _ => {
                        let send =
                            async |items: &[i64], _| Ok(items.iter().map(|_| Ok(())).collect());
                        numbers.send_each(Doubt::Record, send).await
                    }
                }?;
                Ok(())
            };
            p.job(Job::new("load", "1"), work).await
        };
        let end = sim.process("a").start(program).await;
        match is_fine {
            true => end.completed(),
            false => assert_eq!(end.error().kind(), ErrorKind::Misuse, "{way}"),
        }
    }
}

/// It would have no effect: a chunk is written or sent as a whole.
#[tokio::test(start_paused = true)]
async fn r30_at_once_without_a_function_is_refused_before_write_and_before_send() {
    for sends in [false, true] {
        let sim = Sim::new(1);
        let load = async |p: Process, at_once: usize| {
            let work = async |cx: Cx<SimTx>| {
                let numbers = cx.step("load").read(p.numbers(1..=3)).at_once(at_once);
                match sends {
                    false => {
                        let write = async |tx: &mut SimTx, items: &[i64]| {
                            insert_all(tx, "rows", items).await //
                        };
                        numbers.write(write).await?
                    }
                    true => {
                        let send = async |items: &[i64], again| p.deliver(items, again).await;
                        numbers.send(Doubt::Resend, send).await?
                    }
                };
                Ok(())
            };
            p.job(Job::new("load", "1"), work).await
        };
        let a = sim.process("a");
        let error = a.start(async |p| load(p, 2).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        let text = error.to_string();
        assert!(
            text.contains("`load`") && text.contains("`parts`"),
            "{text}"
        );
        assert!(!names(&a).contains(&"page"));
        let b = sim.process("b");
        b.start(async |p| load(p, 1).await).await.completed();
    }
}

/// The numbers 3 and 5 are bad. Writes or sends the others.
async fn with_rejects(p: Process, sends: bool, most: u64) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let numbers = cx.step("load").read(p.numbers(1..=6)).chunks(2);
        let numbers = numbers.max_rejects(most).filter_map(async |n| match n {
            3 | 5 => Err("not this one")?,
            n => Ok((n != 6).then_some(n)),
        });
        match sends {
            false => {
                let write =
                    async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "out", items).await;
                numbers.write(write).await?
            }
            true => {
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                numbers.send(Doubt::Resend, send).await?
            }
        };
        Ok(())
    };
    p.job(Job::new("rejects", "1"), work).await
}

#[tokio::test(start_paused = true)]
async fn r30_max_rejects_is_followed_before_write_and_before_send() {
    for (sends, most) in [false, true]
        .into_iter()
        .flat_map(|s| [0, 1, 2, u64::MAX].map(|m| (s, m)))
    {
        let sim = Sim::new(1);
        let program = async |p| with_rejects(p, sends, most).await;
        let end = sim.process("a").start(program).await;
        let out = match sends {
            false => sim.keys("out"),
            true => sim.sent().iter().map(|sent| sent.item).collect(),
        };
        let rejects = sim.rejects().into_iter().map(|r| (r.position, r.kind));
        let rejects: Vec<_> = rejects.collect();
        let [three, five] = [3, 5].map(|n| (n.into(), "work"));
        let expected = match most {
            0 => (vec![1, 2], vec![]),
            1 => (vec![1, 2, 4], vec![three]),
            _ => (vec![1, 2, 4], vec![three, five]),
        };
        assert_eq!((out, rejects), expected, "max_rejects({most})");
        if most < 2 {
            let error = end.error();
            assert_eq!(error.kind(), ErrorKind::Function, "{error}");
            assert!(whole(&error).contains("not this one"), "{error}");
        } else {
            end.completed();
        }
    }
}

/// Four parts that need a second each.
async fn parts_at_once(p: Process, at_once: usize) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2, 3, 4]));
        files
            .each(at_once, async |part, file: i64| {
                let work = async |tx: &mut SimTx| {
                    sleep(Duration::from_secs(1)).await;
                    tx.insert("files", file, "").await
                };
                Ok(part.tx(work).await?)
            })
            .await?;
        Ok(())
    };
    p.job(Job::new("files", "1"), work).await
}

#[tokio::test(start_paused = true)]
async fn r30_the_parts_at_once_are_followed_or_refused() {
    for (at_once, secs) in [(1, 4), (2, 2), (3, 2), (4, 1), (usize::MAX, 1)] {
        let sim = Sim::new(1);
        let a = sim.process("a");
        a.start(async |p| parts_at_once(p, at_once).await)
            .await
            .completed();
        assert_eq!(sim.elapsed().as_secs(), secs, "each({at_once})");
        assert_eq!(sim.keys("files").len(), 4);
    }
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = a.start(async |p| parts_at_once(p, 0).await).await;
    assert_eq!(end.error().kind(), ErrorKind::Misuse);
    assert!(sim.keys("files").is_empty());
    let b = sim.process("b");
    b.start(async |p| parts_at_once(p, 1).await)
        .await
        .completed();
}

/// Runs a step with the parts 1 and 2, one after the other.
async fn two_parts(
    p: Process,
    each: impl AsyncFn(Part<SimTx>, i64) -> Result<()>,
) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let files = cx.step("files").parts(async || Ok(vec![1, 2]));
        files.each(1, each).await?;
        Ok(())
    };
    p.job(Job::new("files", "1"), work).await
}

/// The whole part is one row.
async fn insert(part: &Part<SimTx>, table: &str, file: i64) -> Result<()> {
    Ok(part.tx(async |tx| tx.insert(table, file, "").await).await?)
}

#[tokio::test(start_paused = true)]
async fn r30_a_part_that_comes_back_without_having_done_anything_is_an_error() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let lazy = async |p| {
        let each = async |part, file| match file {
            1 => Ok(()),
            _ => insert(&part, "files", file).await,
        };
        two_parts(p, each).await
    };
    let error = a.start(lazy).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    let message = whole(&error);
    assert!(
        message.contains("part 0") && !message.contains("part 1"),
        "{message}"
    );
    assert_eq!(states(&sim), ["open"]);

    // The part is not done.
    let b = sim.process("b");
    let each = async |part, file| insert(&part, "files", file).await;
    b.start(async |p| two_parts(p, each).await)
        .await
        .completed();
    assert_eq!(sim.keys("files"), [2, 1]);
}

/// The first use is `files`, and the second one would be `again`.
async fn is_refused(each: impl AsyncFn(Part<SimTx>, i64) -> Result<()>) {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = a.start(async |p| two_parts(p, each).await).await;
    assert!(sim.keys("again").is_empty());
    let error = end.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
}

#[tokio::test(start_paused = true)]
async fn r30_a_second_use_of_a_part_is_an_error() {
    let twice = async |part, file| {
        insert(&part, "files", file).await?;
        insert(&part, "again", file).await
    };
    is_refused(twice).await;
}

#[tokio::test(start_paused = true)]
async fn r30_two_uses_of_a_part_at_the_same_time_are_an_error() {
    let both = async |part, file| {
        let (one, two) = (insert(&part, "files", file), insert(&part, "again", file));
        let (one, two) = tokio::join!(one, two);
        one.and(two)
    };
    is_refused(both).await;
}

#[tokio::test(start_paused = true)]
async fn r30_a_part_has_work_of_its_own_or_steps_but_not_both() {
    let step = async |part: &Part<SimTx>, table, file| {
        let step = part.step(table);
        Ok(step.tx(async |tx| tx.insert(table, file, "").await).await?)
    };
    let work_first = async |part, file| {
        insert(&part, "files", file).await?;
        step(&part, "again", file).await
    };
    is_refused(work_first).await;
    let step_first = async |part, file| {
        step(&part, "files", file).await?;
        insert(&part, "again", file).await
    };
    is_refused(step_first).await;
}

/// The function gives its part away. What it did before that is there, and nothing else.
#[tokio::test(start_paused = true)]
async fn r30_a_part_cannot_be_used_after_its_function_returned() {
    for (works, is_step) in [(false, false), (false, true), (true, false), (true, true)] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let kept = Cell::new(None);
            let each = async |part, file| {
                if works {
                    insert(&part, "files", file).await?;
                }
                kept.set(Some(part));
                Ok(())
            };
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![1]));
                assert_eq!(files.each(1, each).await.is_ok(), works);
                let part = kept.take().expect("it was called");
                let work = async |tx: &mut SimTx| tx.insert("late", 1, "").await;
                let late = match is_step {
                    false => part.tx(work).await,
                    true => part.step("late").tx(work).await,
                };
                let error = late.expect_err("it is too late");
                let what = "after the function that was given the part has returned";
                assert!(error.to_string().contains(what), "{is_step}: {error}");
                assert_eq!(error.kind(), ErrorKind::Misuse);
                Ok(())
            };
            p.job(Job::new("files", "1"), work).await
        };
        sim.process("a").start(program).await;
        assert!(sim.keys("late").is_empty());
        assert_eq!(sim.steps().len(), 1);
    }
}

/// The job goes on as if nothing had happened. No step is left undone, so nothing else would tell.
#[tokio::test(start_paused = true)]
async fn r30_the_job_cannot_hide_that_it_asked_for_something_impossible() {
    async fn is_not_hidden(work: impl AsyncFn(Cx<SimTx>) -> Result<()>) {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let end = a.start(async |p: Process| p.job(Job::new("job", "1"), work).await);
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert_eq!(
            (states(&sim), endings(&sim)),
            (vec!["open"], vec![Some("failed")])
        );
        assert_eq!(sim.keys("rows"), [1]);
    }
    let row = async |tx: &mut SimTx| tx.insert("rows", 1, "").await;
    let late = async |tx: &mut SimTx| tx.insert("rows", 2, "").await;

    is_not_hidden(async |cx| {
        cx.step("same").tx(row).await?;
        let _ = cx.step("same").tx(late).await;
        Ok(())
    })
    .await;
    is_not_hidden(async |cx| {
        cx.step("load").tx(row).await?;
        let _ = cx.step("a > b").tx(late).await;
        Ok(())
    })
    .await;
    let parts = async || Ok(vec![1]);
    is_not_hidden(async |cx| {
        let twice = async |part: Part<SimTx>, _: i64| {
            part.tx(row).await?;
            let _ = part.tx(late).await;
            Ok(())
        };
        cx.step("files").parts(parts).each(1, twice).await?;
        Ok(())
    })
    .await;
    is_not_hidden(async |cx| {
        let kept = Cell::new(None);
        let gives_away = async |part: Part<SimTx>, _: i64| {
            part.tx(row).await?;
            kept.set(Some(part));
            Ok(())
        };
        cx.step("files").parts(parts).each(1, gives_away).await?;
        let _ = kept.take().expect("it was called").tx(late).await;
        Ok(())
    })
    .await;
}

/// The import with settings of its own.
async fn import_with(p: Process, set: impl Fn(Job) -> Job) -> Result<Report<()>, Error> {
    let job = set(Job::new("import", "1"));
    p.job(job, async |cx| load(&p, &cx, "orders").await).await
}

#[tokio::test(start_paused = true)]
async fn r30_a_lease_is_followed_and_one_of_less_than_a_second_is_refused() {
    for millis in [0, 999, 1000, 90_000] {
        let lease = Duration::from_millis(millis);
        let import = async |p| import_with(p, |job| job.lease(lease)).await;
        let sim = Sim::new(1);
        if millis < 1000 {
            let error = sim.process("a").start(import).await.error();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{lease:?}: {error}");
            assert!(sim.runs().is_empty(), "{lease:?}");
            continue;
        }
        let a = sim.process("a").on("commit", 2, Fault::DieBefore);
        assert!(a.start(import).await.died());
        let died = sim.elapsed();
        sim.process("b").start(import).await.completed();
        let waited = sim.elapsed() - died;
        assert!(
            lease - AT_ONCE.min(lease) <= waited && waited < lease + AT_ONCE,
            "{lease:?}: {waited:?}"
        );
    }
}

/// Nobody waits for it, but its end has to be a time that a database knows.
#[tokio::test(start_paused = true)]
async fn r30_a_lease_can_last_a_hundred_years_and_no_longer() {
    let years = |n: u64| Duration::from_secs(n * 365 * 24 * 60 * 60);
    for lease in [years(100), years(101), Duration::MAX] {
        let import = async |p| import_with(p, |job| job.lease(lease)).await;
        let sim = Sim::new(1);
        let end = sim.process("a").start(import).await;
        if lease == years(100) {
            end.completed();
            continue;
        }
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{lease:?}: {error}");
        assert!(sim.runs().is_empty(), "{lease:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn r30_a_patience_of_zero_is_followed_and_nothing_is_tried_again() {
    let import = async |p| import_with(p, |job| job.patience(Duration::ZERO)).await;
    Sim::new(1).process("a").start(import).await.completed();

    let sim = Sim::new(1);
    let a = sim
        .process("a")
        .on("begin", 2, Fault::FailBefore(Cause::Passing));
    let error = a.start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error}");
    assert_eq!(names(&a).iter().filter(|name| **name == "begin").count(), 2);
    assert_eq!(sim.keys("orders"), [1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn r30_a_stall_limit_of_zero_does_not_mean_that_there_is_none() {
    let import = async |p| import_with(p, |job| job.stall_limit(Duration::ZERO)).await;
    let error = Sim::new(1).process("a").start(import).await.error();
    let kinds = [ErrorKind::Misuse, ErrorKind::Stalled];
    assert!(kinds.contains(&error.kind()), "{error}");
}

#[tokio::test(start_paused = true)]
async fn r30_the_longest_time_there_is_can_be_set() {
    let most = Duration::MAX;
    let import = async |p| import_with(p, |job| job.patience(most).stall_limit(most)).await;
    let sim = Sim::new(1);
    let a = sim.process("a").on("begin", 2, Fault::Outage(1000));
    a.start(import).await.completed();
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
}

// ----- R31 -----

/// The start of another job ends with an error of its own, which cannot know who called it.
#[tokio::test(start_paused = true)]
async fn r31_the_error_of_a_job_inside_of_a_step_names_both_steps() {
    let sim = Sim::new(1);
    let work = async |p: Process| {
        let day = async |_| {
            let check = async |cx: Cx<SimTx>| {
                let check = async |_| -> Result<()> { Err("the sums differ".into()) };
                cx.step("check").run(check).await?;
                Ok(())
            };
            let _ = p.job(Job::new("day", "1"), check).await?;
            Ok(())
        };
        let days = async |cx: Cx<SimTx>| {
            cx.step("first day").run(day).await?;
            Ok(())
        };
        p.job(Job::new("days", "1"), days).await
    };
    let error = sim.process("a").start(work).await.error();
    assert_eq!(error.kind(), ErrorKind::Function);
    let row = sim.starts()[0].failure.clone().unwrap();
    for text in [whole(&error), format!("{error:?}"), row] {
        for part in ["`first day`", "`check`", "the sums differ"] {
            assert!(text.contains(part), "{part} is not in: {text}");
        }
    }
}

/// Every call of the engine to the database fails once, and so does every function of the job.
#[tokio::test(start_paused = true)]
async fn r31_every_error_names_its_step_and_says_who_failed() {
    let calm = Sim::new(1).process("a");
    calm.start(everything).await.completed();
    let mut seen = BTreeMap::new();
    for nth in 1..=calm.points().len() {
        let failed = Fault::FailBefore(Cause::Other);
        let a = Sim::new(1).process("a").at(nth, failed);
        let end = a.start(everything).await;
        let point = a.points()[nth - 1].name;
        let End::Returned(Err(error)) = end else {
            // The engine makes such a call again, the other worker does everything, or nothing depends on it.
            let harmless = ["beat", "note", "release", "take"];
            assert!(harmless.contains(&point), "{point}");
            continue;
        };
        let text = whole(&error);
        let is_function = ["day", "page", "deliver"].contains(&point);
        let kind = match is_function {
            true => ErrorKind::Function,
            false => ErrorKind::Database,
        };
        assert_eq!(error.kind(), kind, "{point}: {text}");
        assert!(text.contains("the call failed"), "{point}: {text}");
        // These are about the whole run.
        if !["open", "beat", "finish"].contains(&point) {
            assert!(text.contains("step `"), "{point}: {text}");
        }
        *seen.entry(point).or_insert(0) += 1;
    }
    let expected = [
        "beat",
        "begin",
        "commit",
        "day",
        "deliver",
        "finish",
        "open",
        "page",
        "split",
        "take",
        "unfinished",
    ];
    assert!(seen.keys().eq(&expected), "{seen:?}");
}

// ----- being alone -----

/// Works for some time on a step, and writes who it was.
async fn slow(p: Process, job: Job, secs: u64) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let work = async |_| {
            sleep(Duration::from_secs(secs)).await;
            Ok(())
        };
        cx.step("slow").run(work).await?;
        load(&p, &cx, "orders").await
    };
    p.job(job, work).await
}

fn nightly() -> Job {
    Job::new("nightly", "1")
}

/// Cron starts the job again while the first process is still busy. It hears of the other one after a third of a lease, and the run
/// goes on without it.
#[tokio::test(start_paused = true)]
async fn r2_a_start_that_wants_to_be_alone_is_refused_beside_another_one() {
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let second = async {
        sleep(Duration::from_secs(15)).await;
        let error = b
            .start(async |p| slow(p, nightly().alone(), 0).await)
            .await
            .error();
        assert_eq!(error.kind(), ErrorKind::Running, "{error}");
        assert!(error.to_string().contains("(a)"), "{error}");
        assert!(sim.elapsed() < Duration::from_secs(15) + LEASE / 3 + AT_ONCE);
        assert_eq!(sim.starts().len(), 1, "it is not one of the starts");
    };
    let first = a.start(async |p| slow(p, nightly(), 100).await);
    tokio::join!(async { first.await.completed() }, second);
    assert_eq!(states(&sim), ["completed"]);

    // One that is completed is no reason to refuse anything.
    let c = sim.process("c");
    let report = c
        .start(async |p| slow(p, nightly().alone(), 0).await)
        .await
        .ok();
    assert!(report.already_completed);
}

/// The other process is dead. Nobody can know that before its lease is over, and then the start goes on.
#[tokio::test(start_paused = true)]
async fn r2_a_start_that_wants_to_be_alone_goes_on_after_a_dead_one() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("written", 2, Fault::DieBefore);
    assert!(
        a.start(async |p| slow(p, nightly().alone(), 0).await)
            .await
            .died()
    );
    let b = sim.process("b");
    b.start(async |p| slow(p, nightly().alone(), 0).await)
        .await
        .completed();
    assert!(
        (LEASE..LEASE + 2 * AT_ONCE).contains(&sim.elapsed()),
        "{:?}",
        sim.elapsed()
    );
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
}

/// Two of them have died one after the other. When the lease of the last one is over, the start goes on. The one before that was
/// heard of longer ago, so it is no sign of life.
#[tokio::test(start_paused = true)]
async fn r2_a_start_that_wants_to_be_alone_goes_on_after_two_dead_ones() {
    let sim = Sim::new(1);
    let (a, b) = (sim.process("a"), sim.process("b"));
    let long = async |p| slow(p, nightly(), 1000).await;
    // The second one was heard of last, but its lease is over first.
    let short = async |p| slow(p, nightly().lease(LEASE / 3), 1000).await;
    let first = async {
        let kill = async {
            sleep(Duration::from_secs(12)).await;
            a.kill();
        };
        tokio::join!(a.start(long), kill).0.died()
    };
    let second = async {
        sleep(Duration::from_secs(1)).await;
        let kill = async {
            sleep(Duration::from_secs(12)).await;
            b.kill();
        };
        tokio::join!(b.start(short), kill).0.died()
    };
    assert_eq!(tokio::join!(first, second), (true, true));
    let c = sim.process("c");
    c.start(async |p| slow(p, nightly().alone(), 0).await)
        .await
        .completed();
    // The first one was heard of after 10 seconds.
    let expected = Duration::from_secs(10) + LEASE;
    assert!(
        (expected..expected + 2 * AT_ONCE).contains(&sim.elapsed()),
        "{:?}",
        sim.elapsed()
    );
}

/// Two such starts at the same moment, with every order of their calls. One of them does the work, and the other one is refused.
#[tokio::test(start_paused = true)]
async fn r2_one_of_two_that_want_to_be_alone_works() {
    for seed in 0..50 {
        let sim = Sim::new(seed);
        let alone = async |p: Process| slow(p, nightly().alone(), 40).await;
        let (a, b) = (sim.process("a"), sim.process("b"));
        let ends = tokio::join!(a.start(alone), b.start(alone));
        let refused = <[_; 2]>::from(ends).into_iter().filter(|end| match end {
            End::Returned(Err(e)) => e.kind() == ErrorKind::Running,
            _ => false,
        });
        assert_eq!(refused.count(), 1, "{seed}");
        assert_eq!(states(&sim), ["completed"], "{seed}");
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7], "{seed}");
    }
}

/// The first one was written down, but the answer never came. When it asks once more, its lease is over, and the second one is at work.
/// It has not begun with anything yet, and no process was frozen, so one of the two is refused.
#[tokio::test(start_paused = true)]
async fn r2_one_of_two_that_want_to_be_alone_works_although_an_answer_was_lost() {
    let sim = Sim::new(1);
    let alone = async |p: Process| slow(p, nightly().alone(), 40).await;
    let a = sim.process("a").on("open", 1, Fault::HangAfter);
    let b = sim.process("b");
    let second = async {
        sleep(Duration::from_secs(1)).await;
        b.start(alone).await
    };
    let ends = tokio::join!(a.start(alone), second);
    let refused = <[_; 2]>::from(ends).into_iter().filter(|end| match end {
        End::Returned(Err(e)) => e.kind() == ErrorKind::Running,
        _ => false,
    });
    assert_eq!(refused.count(), 1, "both were at work at the same time");
}

/// It counts for the start that says so. One that does not joins it, and a stop ends the wait.
#[tokio::test(start_paused = true)]
async fn r2_others_can_still_join_a_start_that_wanted_to_be_alone() {
    let sim = Sim::new(1);
    let [a, b, c] = ["a", "b", "c"].map(|name| sim.process(name));
    let first = async {
        let end = a
            .start(async |p| slow(p, nightly().alone(), 100).await)
            .await;
        end.completed();
    };
    let second = async {
        sleep(AT_ONCE).await;
        b.start(async |p| slow(p, nightly(), 100).await)
            .await
            .completed();
    };
    let third = async {
        sleep(2 * AT_ONCE).await;
        let alone = async |p| slow(p, nightly().alone(), 0).await;
        let error = stopped_after(&c, 1000, alone).await;
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error}");
    };
    tokio::join!(first, second, third);
    assert_eq!(sim.starts().len(), 2);
}

// ----- a step that may fail -----

/// How a step can fail for a reason of its own.
const WAYS: [&str; 5] = ["run", "tx", "write", "too many", "part"];

/// The prices cannot be loaded, so the job tells somebody and goes on. After that it fails so many times for another reason.
async fn without_prices(
    p: Process,
    way: &str,
    calls: &Cell<i32>,
    fails: &Cell<i32>,
) -> Result<Report<String>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let step = cx.step("prices");
        let fail = || -> Result<()> {
            calls.set(calls.get() + 1);
            Err("there is no file")?
        };
        let failed = match way {
            "run" => step.run(async |_| fail()).await.err(),
            "tx" => {
                let work = async |tx: &mut SimTx| {
                    tx.insert("prices", 1, "").await?;
                    fail()
                };
                step.tx(work).await.err()
            }
            "write" => {
                let write = async |tx: &mut SimTx, items: &[i64]| match items.contains(&5) {
                    true => fail(),
                    false => insert_all(tx, "prices", items).await,
                };
                step.read(p.numbers(1..=7))
                    .chunks(3)
                    .write(write)
                    .await
                    .err()
            }
            "too many" => {
                let items = step
                    .read(p.numbers(1..=7))
                    .chunks(3)
                    .map(async |n| match n {
                        5 => fail().map(|()| n),
                        n => Ok(n),
                    });
                items
                    .write(async |tx, items| insert_all(tx, "prices", items).await)
                    .await
                    .err()
            }
            _ => {
                let each = async |part: Part<SimTx>, n: i64| {
                    let inner = part.step("inner").run(async |_| match n {
                        2 => fail(),
                        _ => Ok(()),
                    });
                    Ok(inner.await?)
                };
                step.parts(async || Ok(vec![1, 2, 3]))
                    .each(2, each)
                    .await
                    .err()
            }
        };
        let failed = failed.expect("it cannot work");
        let why = failed.to_string();
        cx.go_on_without(failed).await?;
        let tell = async |tx: &mut SimTx| {
            tx.insert("told", 1, &why).await?;
            p.point("told").await
        };
        cx.step("tell somebody").tx(tell).await?;
        if fails.get() > 0 {
            fails.set(fails.get() - 1);
            Err("something else is wrong")?;
        }
        load(&p, &cx, "orders").await?;
        Ok("without prices".into())
    };
    p.job(Job::new("shop", "1"), work).await
}

/// The later starts take the same way, without trying the step again. What it has saved stays.
#[tokio::test(start_paused = true)]
async fn r4_a_job_can_go_on_without_a_step_that_has_failed() {
    for way in WAYS {
        let sim = Sim::new(1);
        let (calls, fails) = (Cell::new(0), Cell::new(2));
        let shop = async |p| without_prices(p, way, &calls, &fails).await;
        for name in ["a", "b"] {
            let error = sim.process(name).start(shop).await.error();
            assert!(whole(&error).contains("something else"), "{way}: {error:?}");
            let steps = error.steps().iter();
            let prices = steps.clone().find(|step| step.name == "prices").expect(way);
            let failure = prices.failure.as_deref().unwrap_or_default();
            assert!(
                prices.done && failure.contains("there is no file"),
                "{way}: {prices:?}"
            );
        }
        let report = sim.process("c").start(shop).await.ok();
        assert_eq!(
            (report.value.as_str(), calls.get()),
            ("without prices", 1),
            "{way}"
        );
        assert_eq!(states(&sim), ["completed"], "{way}");
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7], "{way}");
        assert_eq!(sim.rows("told").len(), 1, "{way}");
        let saved = match way {
            "write" => vec![1, 2, 3],
            "too many" => vec![1, 2, 3, 4],
            _ => vec![],
        };
        assert_eq!(sim.keys("prices"), saved, "{way}");
        let failure = sim.steps()[0].failure.clone().expect(way);
        assert!(failure.contains("there is no file"), "{way}: {failure}");
    }
}

/// The first start has written 1 to 6 and is killed. The second one writes 7, and then it cannot go on, so the job goes on without the
/// step. It counts as done from then on, so the report has the counts of all starts, as the tables and every later report have them.
#[tokio::test(start_paused = true)]
async fn r4_the_report_counts_everything_that_a_failed_step_has_saved() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("prices").read(p.numbers(1..=9)).chunks(3);
            let items = items.map(async |n| match n {
                8 => Err("there is no such price")?,
                n => Ok(n),
            });
            let write = async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "prices", items).await;
            if let Err(error) = items.write(write).await {
                cx.go_on_without(error).await?;
            }
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("commit", 2, Fault::DieAfter);
    assert!(a.start(program).await.died());
    let second = sim.process("b").start(program).await.ok();
    let later = sim.process("c").start(program).await.ok();
    assert_eq!(sim.keys("prices"), [1, 2, 3, 4, 5, 6, 7]);
    let counts = |report: &Report<()>| (report.steps[0].done, report.steps[0].counts.written);
    assert_eq!(counts(&later), (true, 7));
    assert_eq!(counts(&second), (true, 7));
}

/// The same for a step inside of a part. What it has saved counts for the step around it as well, and this number stays in the tables.
#[tokio::test(start_paused = true)]
async fn r4_the_step_around_a_failed_one_counts_everything_that_was_saved_inside() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, _: i64| {
                let items = part.step("prices").read(p.numbers(1..=9)).chunks(3);
                let items = items.map(async |n| match n {
                    8 => Err("there is no such price")?,
                    n => Ok(n),
                });
                let write =
                    async |tx: &mut SimTx, items: &[i64]| insert_all(tx, "prices", items).await;
                if let Err(error) = items.write(write).await {
                    cx.go_on_without(error).await?;
                }
                Ok(())
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            Ok(files.each(1, each).await?.written)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("commit", 2, Fault::DieAfter);
    assert!(a.start(program).await.died());
    let report = sim.process("b").start(program).await.ok();
    assert_eq!(sim.keys("prices"), [1, 2, 3, 4, 5, 6, 7]);
    let parts = sim.parts().into_iter();
    let written: Vec<_> = parts.map(|part| (part.step, part.counts.written)).collect();
    let expected = [("files", 7), ("files[0] > prices", 7)];
    assert_eq!(written, expected.map(|(step, n)| (step.to_owned(), n)));
    assert_eq!(report.value, 7);
}

/// The same for a step inside of a part. The first start dies after that, and the next one takes the same way in this part.
#[tokio::test(start_paused = true)]
async fn r4_a_part_can_go_on_without_a_step_inside_of_it() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, n: i64| {
                let check = part.step("check").run(async |_| match n {
                    2 => {
                        calls.set(calls.get() + 1);
                        Err("it is broken")?
                    }
                    _ => Ok(()),
                });
                let found = match check.await {
                    Ok(()) => "good",
                    Err(error) => {
                        cx.go_on_without(error).await?;
                        "bad"
                    }
                };
                p.point("checked").await?;
                part.step("note")
                    .tx(async |tx| tx.insert("files", n, found).await)
                    .await?;
                Ok(())
            };
            cx.step("files")
                .parts(async || Ok(vec![1, 2, 3]))
                .each(1, each)
                .await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("checked", 2, Fault::DieAfter);
    assert!(a.start(program).await.died());
    sim.process("b").start(program).await.completed();
    let mut files: Vec<_> = sim
        .rows("files")
        .into_iter()
        .map(|row| (row.key, row.value))
        .collect();
    files.sort();
    assert_eq!(
        files,
        [(1, "good"), (2, "bad"), (3, "good")].map(|(n, found)| (n, found.to_owned()))
    );
    assert_eq!(calls.get(), 1);
    let failed: Vec<_> = sim
        .steps()
        .into_iter()
        .filter(|step| step.failure.is_some())
        .collect();
    assert_eq!((failed.len(), &*failed[0].step), (1, "files[1] > check"));
}

/// Whatever happens in between, the job takes the same way in the end.
#[test]
fn r4_a_job_goes_on_without_the_step_whatever_happens() {
    for way in WAYS {
        let shop = async move |p| {
            let (calls, fails) = (Cell::new(0), Cell::new(0));
            without_prices(p, way, &calls, &fails).await
        };
        let explorer = Explorer::new(shop, move |sim: &Sim, _: &Case| {
            assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
            assert_eq!(sim.rows("told").len(), 1);
            let steps = sim.steps();
            let prices = steps.iter().find(|step| step.step == "prices");
            assert!(prices.is_some_and(|step| step.failure.is_some()));
            assert!(sim.leases().is_empty());
        });
        explorer.pairs(100).run();
    }
}

/// These say nothing about the work of the step, so the next start has to do it. The error comes back.
#[tokio::test(start_paused = true)]
async fn r4_a_job_cannot_go_on_after_any_error() {
    // The start was asked to stop.
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let error = load(&p, &cx, "orders")
                .await
                .expect_err("it was asked to stop");
            cx.go_on_without(*error.downcast::<Error>().expect("it is one of the engine"))
                .await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("written", 1, Fault::Stop);
    assert_eq!(a.start(program).await.error().kind(), ErrorKind::Stopped);
    assert_eq!(sim.steps()[0].failure, None);

    // An error that no step of this run has returned: one of another run, also if that one is in another database and has the same
    // number, and one that the job has made itself.
    for other in ["run", "database", "none"] {
        let (sim, second) = (Sim::new(1), Sim::new(1));
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let fails = async |cx: Cx<SimTx>| {
                    cx.step("load")
                        .run(async |_| Err::<(), _>("broken".into()))
                        .await?;
                    Ok(())
                };
                let there = match other {
                    "database" => &second.process("b"),
                    _ => &p,
                };
                let inner = there.job(Job::new("other", "1"), fails).await;
                let error = match other {
                    "none" => Error::new(ErrorKind::Function, "broken"),
                    _ => inner.expect_err("it is broken"),
                };
                cx.step("load").run(async |_| Ok(())).await?;
                let _ = cx.go_on_without(error).await;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = sim.process("a").start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{other}: {error:?}");
        if other == "database" {
            assert_eq!(sim.runs()[0].run, second.runs()[0].run);
        }
        let failed = sim
            .steps()
            .into_iter()
            .filter(|step| step.failure.is_some());
        assert_eq!(failed.count(), 0);
    }
}

/// Two parts fail: one because of its work, and one because its input was changed. They are inside of another one, whose function puts
/// their error into one of its own.
#[tokio::test(start_paused = true)]
async fn r4_an_error_around_several_others_hides_none_of_them() {
    async fn program<I>(p: Process, inputs: [I; 2]) -> Result<Report<()>, Error>
    where
        I: Serialize + DeserializeOwned + Clone,
    {
        let work = async |cx: Cx<SimTx>| {
            let row = async |part: Part<SimTx>, _: I| {
                Ok(part.run(async |_| Err("it is broken")?).await?)
            };
            let file = async |part: Part<SimTx>, _: i64| {
                let rows = part.step("rows").parts(async || Ok(inputs.to_vec()));
                let rows = rows.each(1, row).await;
                Ok(rows.map(drop).map_err(std::io::Error::other)?)
            };
            let files = cx.step("files").parts(async || Ok(vec![1]));
            if let Err(error) = files.each(1, file).await {
                cx.go_on_without(error).await?;
            }
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    }
    let sim = Sim::new(1);
    let a = sim.process("a").on("take", 4, Fault::DieAfter);
    assert!(a.start(async |p| program(p, [1, 300]).await).await.died());
    let b = sim.process("b");
    let error = b.start(async |p| program(p, [1_u8, 2]).await).await.error();
    let failures: Vec<_> = sim.steps().into_iter().map(|step| step.failure).collect();
    assert_eq!(failures, [None, None], "{error:?}");
    assert!(whole(&error).contains("it is broken"), "{error:?}");
}

/// Two parts have failed: the function of one, and the program cannot read the input of the other one any more, because its type was
/// changed. The first alone would be a reason to go on without the step, but the second says nothing against its work.
#[tokio::test(start_paused = true)]
async fn r4_a_job_cannot_go_on_if_one_of_several_errors_is_not_about_the_work() {
    async fn program<I>(p: Process, inputs: [I; 2]) -> Result<Report<()>, Error>
    where
        I: Serialize + DeserializeOwned + Clone,
    {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, _: I| {
                Ok(part.run(async |_| Err("it is broken")?).await?)
            };
            let files = cx.step("files").parts(async || Ok(inputs.to_vec()));
            if let Err(error) = files.each(1, each).await {
                cx.go_on_without(error).await?;
            }
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    }
    let sim = Sim::new(1);
    let a = sim.process("a").on("take", 2, Fault::DieAfter);
    assert!(a.start(async |p| program(p, [1, 300]).await).await.died());
    let b = sim.process("b");
    let error = b.start(async |p| program(p, [1_u8, 2]).await).await.error();
    assert_eq!(sim.steps()[0].failure, None, "{error:?}");
    assert!(whole(&error).contains("it is broken"), "{error:?}");
}

/// The first start writes 1 to 3 and dies. The second one cannot write 4, and the job goes on without the step. Its report has what both
/// of them have done, and so has the one of the part around it.
#[tokio::test(start_paused = true)]
async fn r16_the_report_of_a_step_without_which_the_job_goes_on_has_what_was_done_before() {
    for is_inside in [false, true] {
        let sim = Sim::new(1);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let without = async |step: Step<SimTx>| -> Result<()> {
                    let write = async |tx: &mut SimTx, items: &[i64]| match items.contains(&4) {
                        true => Err("there is no room")?,
                        false => insert_all(tx, "rows", items).await,
                    };
                    let items = step.read(p.numbers(1..=7)).chunks(3);
                    if let Err(error) = items.write(write).await {
                        cx.go_on_without(error).await?;
                    }
                    Ok(())
                };
                if !is_inside {
                    return without(cx.step("load")).await;
                }
                let each = async |part: Part<SimTx>, _: i64| without(part.step("load")).await;
                cx.step("files")
                    .parts(async || Ok(vec![1]))
                    .each(1, each)
                    .await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        // The second save is the one of 4 to 6.
        let a = sim.process("a").on("begin", 2, Fault::DieBefore);
        assert!(a.start(program).await.died());
        let report = sim.process("b").start(program).await.ok();
        let step = &report.steps[0];
        assert!(step.done, "{report:?}");
        assert_eq!(
            (step.counts.read, step.counts.written),
            (3, 3),
            "inside: {is_inside}"
        );
    }
}

/// The run is completed, and the start only looks at what it has done. The database does not answer the first time. The report must not
/// look as if there had been no step at all, so it is asked again, and if that is no use, the start says so.
#[tokio::test(start_paused = true)]
async fn r19_the_steps_of_a_completed_run_are_asked_for_again() {
    let sim = Sim::new(1);
    sim.process("a").start(import).await.completed();
    let b = sim.process("b");
    let b = b.on("steps", 1, Fault::FailBefore(Cause::Passing));
    let report = b.start(import).await.ok();
    assert!(report.already_completed);
    assert_eq!(report.steps[0].counts.written, 7);

    let c = sim.process("c").on("steps", 1, Fault::Outage(100_000));
    let error = c.start(import).await.error();
    assert_eq!(error.kind(), ErrorKind::Unavailable, "{error:?}");
}

/// The first file is broken for `a`, which thinks about it for a while. Meanwhile `b` takes this file and works on it. Then the job
/// goes on without the step in `a`, so `b` cannot save anything for it, and goes on without it as well.
#[tokio::test(start_paused = true)]
async fn r4_nobody_works_on_a_step_without_which_the_job_goes_on() {
    let sim = Sim::new(1);
    let program = async |p: Process, is_first: bool| {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    if n == 1 && is_first {
                        Err("broken")?;
                    }
                    for _ in 0..5 * n {
                        sleep(Duration::from_secs(10)).await;
                        tx.get("rows", 0).await?;
                    }
                    tx.insert("rows", n, "").await
                };
                Ok(part.tx(work).await?)
            };
            let files = cx.step("files").parts(async || Ok(vec![1, 0]));
            let error = files
                .each(1, each)
                .await
                .expect_err("one of them is broken");
            if is_first {
                sleep(Duration::from_secs(10)).await;
            }
            cx.go_on_without(error).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(5)).await;
        b.start(async |p| program(p, false).await).await
    };
    let (first, second) = tokio::join!(a.start(async |p| program(p, true).await), later);
    first.completed();
    second.completed();
    assert_eq!(states(&sim), ["completed"]);
    assert_eq!(
        sim.keys("rows"),
        [0],
        "what the second one did for the first file"
    );
    assert!(sim.leases().is_empty());
}

/// The step has failed in one process, and another one does it while the first one still thinks about that. They must not take
/// different ways, so the first one ends, and the next start goes on after the step.
#[tokio::test(start_paused = true)]
async fn r4_a_job_cannot_go_on_without_a_step_that_somebody_else_has_done() {
    let sim = Sim::new(1);
    let program = async |p: Process, is_broken: bool| {
        let work = async |cx: Cx<SimTx>| {
            let prices = cx.step("prices").tx(async |tx| match is_broken {
                true => Err("broken")?,
                false => tx.insert("prices", 1, "").await,
            });
            if let Err(error) = prices.await {
                sleep(Duration::from_secs(5)).await;
                cx.go_on_without(error).await?;
                cx.step("tell somebody")
                    .tx(async |tx| tx.insert("told", 1, "").await)
                    .await?;
            }
            sleep(Duration::from_secs(10)).await;
            load(&p, &cx, "orders").await
        };
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let later = async {
        sleep(Duration::from_secs(1)).await;
        b.start(async |p| program(p, false).await).await
    };
    let (first, second) = tokio::join!(a.start(async |p| program(p, true).await), later);
    let error = first.error();
    assert_eq!(error.kind(), ErrorKind::Lost, "{error:?}");
    assert!(error.to_string().contains("has done meanwhile"), "{error}");
    second.completed();
    assert!(sim.rows("told").is_empty());
    assert_eq!(sim.steps()[0].failure, None);
}

/// Somebody gives the run up at that moment.
#[tokio::test(start_paused = true)]
async fn r4_a_job_cannot_go_on_without_a_step_of_a_run_that_was_given_up() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let step = cx
                .step("prices")
                .run(async |_| Err::<(), _>("broken".into()));
            let error = step.await.expect_err("it is broken");
            sim.abandon("job", "1").await?;
            cx.go_on_without(error).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Abandoned, "{error:?}");
    assert!(whole(&error).contains("broken"), "{error:?}");
}

/// The program does not have the step any more. An operator takes it out of the run, which can be completed then. A step
/// that is done, one that is not there and one that somebody works on stay. If the program comes to the step all the same,
/// it is told so.
#[tokio::test(start_paused = true)]
async fn r4_a_step_can_be_taken_out_of_a_run() {
    let sim = Sim::new(1);
    let program = async |p: Process, has_step: bool| {
        let work = async |cx: Cx<SimTx>| {
            load(&p, &cx, "orders").await?;
            if has_step {
                let files = cx.step("files").parts(async || Ok(vec![1]));
                let each = async |part: Part<SimTx>, _: i64| {
                    part.step("inner")
                        .run(async |_| Err::<(), _>("broken".into()))
                        .await?;
                    Ok(())
                };
                files.each(1, each).await?;
            }
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a");
    a.start(async |p| program(p, true).await).await.error();
    let b = sim.process("b");
    let error = b.start(async |p| program(p, false).await).await.error();
    assert_eq!(error.kind(), ErrorKind::Unfinished);
    assert!(error.to_string().contains("`drop_step`"), "{error}");
    for step in ["load", "nothing"] {
        let refused = sim.drop_step("job", "1", step).await.unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
    }
    sim.drop_step("job", "1", "files").await.unwrap();
    let c = sim.process("c");
    let error = c.start(async |p| program(p, true).await).await.error();
    assert!(whole(&error).contains(TAKEN_OUT), "{error:?}");
    let failures: Vec<_> = sim.steps().into_iter().map(|step| step.failure).collect();
    let taken_out = Some(TAKEN_OUT.to_owned());
    assert_eq!(failures, [None, taken_out.clone(), taken_out]);
    let d = sim.process("d");
    d.start(async |p| program(p, false).await).await.completed();
}

/// Every part is done, but what comes after the work of the last one has failed. This is an error of a function with which the step has
/// ended. The job goes on, because nothing is left to do, or the error comes back. But the job has not used the engine in a wrong way.
#[tokio::test(start_paused = true)]
async fn r4_a_job_can_go_on_after_an_error_that_came_after_the_work_of_a_part() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![1, 2]));
            let each = async |part: Part<SimTx>, n: i64| {
                part.tx(async |tx| tx.insert("files", n, "").await).await?;
                match n {
                    2 => Err("the file cannot be moved away")?,
                    _ => Ok(()),
                }
            };
            if let Err(error) = files.each(1, each).await {
                assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
                cx.go_on_without(error).await?;
            }
            load(&p, &cx, "orders").await
        };
        p.job(Job::new("job", "1"), work).await
    };
    match sim.process("a").start(program).await {
        End::Returned(Err(error)) => assert_eq!(error.kind(), ErrorKind::Function, "{error:?}"),
        end => end.completed(),
    }
}

/// The type of what a step returns was changed, so the next start cannot read it. This says nothing about the work of the step. The
/// error comes back, and is not one about a wrong use of the engine.
#[tokio::test(start_paused = true)]
async fn r4_an_error_about_the_result_of_a_step_comes_back() {
    let sim = Sim::new(1);
    let old = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let day = cx.step("day").run(async |_| Ok("monday".to_string()));
            let _: String = day.await?;
            Err::<(), _>("something else is wrong".into())
        };
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(old).await.error();
    let new = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let day: Result<i64, Error> = cx.step("day").run(async |_| Ok(1)).await;
            let error = day.expect_err("a text is no number");
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            Ok(cx.go_on_without(error).await?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    let error = sim.process("b").start(new).await.error();
    assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
}

/// Beside `prices` there is a step `prices[kr]`, which no part of `prices` has anything to do with. The first one fails, and
/// the job goes on without it. The other one is at work at that moment, and what it does is saved.
#[tokio::test(start_paused = true)]
async fn r4_a_step_beside_the_failed_one_is_done_although_its_name_begins_with_the_same() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let all = async {
                let prices = cx.step("prices");
                let prices = prices.run(async |_| Err::<(), _>("broken".into()));
                let error = prices.await.expect_err("it is broken");
                cx.go_on_without(error).await
            };
            let korea = cx.step("prices[kr]").tx(async |tx| {
                sleep(Duration::from_secs(5)).await;
                tx.insert("prices", 82, "").await
            });
            let (all, korea) = tokio::join!(all, korea);
            all?;
            Ok(korea?)
        };
        p.job(Job::new("job", "1"), work).await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(sim.keys("prices"), [82]);
    let failed = sim
        .steps()
        .into_iter()
        .filter(|step| step.failure.is_some());
    let failed: Vec<_> = failed.map(|step| step.step).collect();
    assert_eq!(failed, ["prices"]);
}

/// The program does not have `prices` any more, but still `prices[kr]`, which is done. An operator takes the first one out
/// of the run, and the next start does not do the other one again.
#[tokio::test(start_paused = true)]
async fn r4_a_step_that_is_done_stays_although_its_name_begins_like_the_one_taken_out() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let program = async |p: Process, has_all: bool| {
        let work = async |cx: Cx<SimTx>| {
            let korea = cx.step("prices[kr]").run(async |_| {
                calls.set(calls.get() + 1);
                Ok(())
            });
            korea.await?;
            if has_all {
                let prices = cx.step("prices");
                prices.run(async |_| Err::<(), _>("broken".into())).await?;
            }
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a");
    a.start(async |p| program(p, true).await).await.error();
    sim.drop_step("job", "1", "prices").await.unwrap();
    let ends = sim.steps().into_iter().map(|s| (s.step, s.failure));
    let taken_out = Some(TAKEN_OUT.to_owned());
    let expected = [("prices[kr]".into(), None), ("prices".into(), taken_out)];
    assert_eq!(ends.collect::<Vec<_>>(), expected);
    let b = sim.process("b");
    b.start(async |p| program(p, false).await).await.completed();
    assert_eq!(calls.get(), 1);
}

// ----- asked to stop by somebody else -----

/// Somebody asks all processes that work on the run, and not the ones that start later. They hear of it with their next heartbeat.
#[tokio::test(start_paused = true)]
async fn r29_a_run_can_be_stopped_from_outside_of_its_processes() {
    let sim = Sim::new(1);
    let parts = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok((1..=40).collect()));
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |tx: &mut SimTx| {
                    sleep(Duration::from_secs(10)).await;
                    tx.insert("orders", n, "").await
                };
                Ok(part.tx(work).await?)
            };
            files.each(1, each).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let asked = async {
        sleep(Duration::from_secs(45)).await;
        assert_eq!(sim.stop("job", "1").await.unwrap(), 2);
        sim.elapsed()
    };
    let (first, second, asked) = tokio::join!(a.start(parts), b.start(parts), asked);
    for end in [first, second] {
        assert_eq!(end.error().kind(), ErrorKind::Stopped);
    }
    // A third of a lease until they hear of it, and the time for the part they are at.
    let took = sim.elapsed() - asked;
    assert!(
        took < LEASE / 3 + Duration::from_secs(10) + AT_ONCE,
        "{took:?}"
    );
    assert_eq!(endings(&sim), [Some("stopped"), Some("stopped")]);
    assert!(all_given_back(&sim));

    sim.process("c").start(parts).await.completed();
    assert_eq!(sim.keys("orders").len(), 40);
    let refused = sim.stop("job", "1").await.unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
}

// ----- what others get to read -----

/// The text of an error can have data of an item in it. What the job does not want to have in the tables is not there, but the job
/// itself gets all of it.
#[tokio::test(start_paused = true)]
async fn r31_the_job_can_keep_data_out_of_the_tables() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let job = Job::new("job", "1").mask(|text| text.replace("4111-1111", "***"));
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("load").read(p.numbers(1..=3)).max_rejects(1);
            let items = items.map(async |n| match n {
                1 => Ok(n),
                n => Err(format!("{n}: the card 4111-1111 is not valid"))?,
            });
            items
                .write(async |tx, items| insert_all(tx, "orders", items).await)
                .await?;
            Ok(())
        };
        p.job(job, work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert!(
        whole(&error).contains("3: the card 4111-1111 is not valid"),
        "{error:?}"
    );
    assert_eq!(sim.rejects()[0].reason, "2: the card *** is not valid");
    let failure = sim.starts()[0].failure.clone().unwrap();
    assert!(
        failure.contains("the card ***") && !failure.contains("4111"),
        "{failure}"
    );
}

/// The first start hears for 30 seconds nothing after it has opened the run, and by then another one has completed it. Then a failover
/// takes all of that back. The first start has done nothing, so it cannot complete the run, or nobody would ever do the work again.
#[tokio::test(start_paused = true)]
async fn r12_a_run_that_was_completed_by_another_start_is_not_completed_again_without_its_work() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let write = async |tx: &mut SimTx| tx.insert("rows", 1, "").await;
            cx.step("write").tx(write).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let a = sim.process("a").on("open", 1, Fault::HangAfter);
    // The split, the take, the step and the end of the run.
    let a = a.on("finish", 1, Fault::Failover(4));
    let (b, c) = (sim.process("b"), sim.process("c"));
    let (_, b) = tokio::join!(a.start(program), b.start(program));
    b.completed();
    let _ = c.start(program).await;
    assert_eq!(sim.keys("rows"), [1], "completed: {}", sim.completed());
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! {
        r29_no_item_is_to_blame_after_the_writer_was_told_to_stop
        r29_no_item_is_to_blame_if_the_stop_comes_while_the_bad_one_is_looked_for
    }
}
