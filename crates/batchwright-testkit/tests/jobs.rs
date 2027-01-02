//! Small jobs of the real engine, each with every fault at every point.

use batchwright::store::Cause;
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;
use tokio::task::{JoinHandle, LocalSet, spawn_local};
use tokio::time::sleep;

/// Writes the numbers 1 to 7 in chunks of 3.
async fn import(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("import", "1"), async |cx| {
        let orders = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        orders
            .write(async |tx, items| {
                for n in items {
                    tx.insert("orders", *n, "new").await?;
                }
                p.point("written").await
            })
            .await?;
        Ok(())
    })
    .await
}

fn is_imported_once(sim: &Sim, _: &Case) {
    assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5, 6, 7]);
    let counts = sim.parts()[0].counts;
    assert_eq!((counts.read, counts.written, counts.rejected), (7, 7, 0));
    assert!(sim.rejects().is_empty());
}

#[test]
fn a_chunked_write() {
    Explorer::new(import, is_imported_once).run();
}

#[test]
fn a_chunked_write_by_two_processes() {
    Explorer::new(import, is_imported_once).processes(2).run();
}

/// Sends the numbers 1 to 7 in chunks of 3.
async fn mail(p: Process, doubt: Doubt) -> Result<Report<()>, Error> {
    p.job(Job::new("mail", "1"), async |cx| {
        let mails = cx.step("send").read(p.numbers(1..=7)).chunks(3);
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        mails.send(doubt, send).await?;
        Ok(())
    })
    .await
}

/// A failover can lose the note about a chunk that went out. No rule promises anything then.
fn without_failover() -> impl Iterator<Item = Fault> {
    let all = Fault::all().into_iter();
    all.filter(|fault| !matches!(fault, Fault::Failover(_)))
}

fn is_sent_at_least_once(sim: &Sim, _: &Case) {
    for n in 1..=7 {
        let sent: Vec<_> = sim.sent().into_iter().filter(|s| s.item == n).collect();
        assert!(!sent.is_empty(), "{n} was never sent");
        let first = sent.iter().filter(|s| !s.again).count();
        assert!(first <= 1, "{n} was sent twice as if for the first time");
    }
    let counts = sim.parts()[0].counts;
    assert_eq!((counts.read, counts.written, counts.in_doubt), (7, 7, 0));
}

fn is_sent_at_most_once(sim: &Sim, case: &Case) {
    let in_doubt: Vec<_> = sim.rejects().iter().map(|r| r.position.as_i64()).collect();
    for n in 1..=7 {
        let sent = sim.sent().iter().filter(|s| s.item == n).count();
        assert!(sent <= 1, "{n} was sent twice");
        let recorded = in_doubt.contains(&Some(n));
        assert!(sent == 1 || recorded, "{n} has disappeared");
    }
    assert!(
        in_doubt.len() <= 3 * case.faults.len(),
        "one chunk for each crash"
    );
    let counts = sim.parts()[0].counts;
    assert_eq!(counts.in_doubt as usize, in_doubt.len());
    assert_eq!((counts.read, counts.written + counts.in_doubt), (7, 7));
}

fn explore_repeated(processes: usize) {
    let mail = async |p| mail(p, Doubt::Resend).await;
    let explorer = Explorer::new(mail, is_sent_at_least_once).faults(without_failover());
    explorer.processes(processes).run();
}

#[test]
fn a_send_that_is_repeated() {
    explore_repeated(1);
}

#[test]
fn a_send_that_is_repeated_by_two_processes() {
    explore_repeated(2);
}

fn explore_recorded(processes: usize) {
    let mail = async |p| mail(p, Doubt::Record).await;
    let explorer = Explorer::new(mail, is_sent_at_most_once).faults(without_failover());
    explorer.processes(processes).run();
}

#[test]
fn a_send_that_is_recorded() {
    explore_recorded(1);
}

#[test]
fn a_send_that_is_recorded_by_two_processes() {
    explore_recorded(2);
}

/// Writes three files of 4 rows, two files at the same time.
async fn files(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("files", "1"), async |cx| {
        let files = cx.step("files").parts(async || Ok(vec![10, 20, 30]));
        files
            .each(2, async |part, file: i64| {
                let rows = part.read(p.numbers(file..file + 4)).chunks(2);
                rows.write(async |tx, items| {
                    for n in items {
                        tx.insert("rows", *n, file).await?;
                    }
                    p.point("written").await
                })
                .await?;
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

#[test]
fn parts_worked_on_by_two_processes() {
    let explorer = Explorer::new(files, |sim, _| {
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, [10, 11, 12, 13, 20, 21, 22, 23, 30, 31, 32, 33]);
        let parts = sim.parts();
        assert_eq!(parts.len(), 3);
        assert!(parts.iter().all(|part| part.counts.written == 4));
    });
    explorer.processes(2).run();
}

/// Writes two files at the same time, each with a step for its rows and one for the sum of them.
async fn steps_in_parts(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("nested", "1"), async |cx| {
        let files = cx.step("files").parts(async || Ok(vec![10, 20]));
        files
            .each(2, async |part, file: i64| {
                let load = part.step("load").read(p.numbers(file..file + 3));
                load.chunks(2)
                    .write(async |tx, items| {
                        for n in items {
                            tx.insert("rows", *n, file).await?;
                        }
                        Ok(())
                    })
                    .await?;
                let sum = part.step("sum");
                sum.tx(async |tx| tx.insert("sums", file, 3).await).await?;
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

fn is_each_part_done_once(sim: &Sim, _: &Case) {
    let [mut rows, mut sums] = ["rows", "sums"].map(|table| sim.keys(table));
    rows.sort();
    sums.sort();
    assert_eq!(rows, [10, 11, 12, 20, 21, 22]);
    assert_eq!(sums, [10, 20]);
}

#[test]
fn steps_in_parts_of_another_step() {
    Explorer::new(steps_in_parts, is_each_part_done_once).run();
}

#[test]
fn steps_in_parts_of_another_step_by_two_processes() {
    let explorer = Explorer::new(steps_in_parts, is_each_part_done_once);
    explorer.processes(2).run();
}

/// A step that works outside of the database, and two that write into it.
async fn steps(p: Process) -> Result<Report<i64>, Error> {
    p.job(Job::new("steps", "1"), async |cx| {
        let work = async |_again| {
            p.point("work").await?;
            Ok(5)
        };
        let day: i64 = cx.step("day").run(work).await?;
        let insert = async |tx: &mut SimTx| {
            tx.insert("rows", day, "").await?;
            Ok(day + 1)
        };
        let next: i64 = cx.step("sum").tx(insert).await?;
        let last = cx.step("last");
        last.tx(async |tx| tx.insert("rows", next, "").await)
            .await?;
        Ok(next)
    })
    .await
}

fn is_each_step_done_once(sim: &Sim, _: &Case) {
    let mut rows = sim.keys("rows");
    rows.sort();
    assert_eq!(rows, [5, 6]);
    assert_eq!(sim.runs()[0].value, Some(6.into()));
}

#[test]
fn steps_one_after_the_other() {
    Explorer::new(steps, is_each_step_done_once).run();
}

#[test]
fn steps_one_after_the_other_by_two_processes() {
    let explorer = Explorer::new(steps, is_each_step_done_once);
    explorer.processes(2).run();
}

/// Sets aside the number 2, whose own function fails, and the number 5, which the database refuses.
async fn rejects(p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("rejects", "1"), async |cx| {
        let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let items = items.max_rejects(2).map(async |n| match n {
            2 => Err("not this one")?,
            n => Ok(n),
        });
        items
            .write(async |tx, items| {
                for n in items {
                    if *n == 5 {
                        tx.fail(Cause::Data).await?;
                    }
                    tx.insert("orders", *n, "new").await?;
                }
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

fn are_two_set_aside(sim: &Sim, _: &Case) {
    assert_eq!(sim.keys("orders"), [1, 3, 4, 6, 7]);
    let rejects = sim.rejects().into_iter();
    let rejects: Vec<_> = rejects.map(|r| (r.position, r.kind)).collect();
    assert_eq!(rejects, [(2.into(), "work"), (5.into(), "write")]);
    let counts = sim.parts()[0].counts;
    assert_eq!((counts.read, counts.written, counts.rejected), (7, 5, 2));
}

#[test]
fn items_that_are_set_aside() {
    Explorer::new(rejects, are_two_set_aside).run();
}

#[test]
fn items_that_are_set_aside_by_two_processes() {
    let explorer = Explorer::new(rejects, are_two_set_aside);
    explorer.processes(2).run();
}

async fn ended<T>(task: JoinHandle<Result<T, Error>>) -> Result<T> {
    Ok(task.await??)
}

/// Each part has two steps, which run in tasks of their own as `tokio::spawn` makes them. If one of them fails, the job does
/// not wait for the other one: that is left behind, and the program starts the job once more at once. What is called after
/// the end of its own start is noted.
async fn tasks(p: Process) -> Result<Report<()>, Error> {
    let start = async || {
        let over = Rc::new(Cell::new(false));
        let work = async |cx: Cx<SimTx>| {
            let lists = cx.step("lists").parts(async || Ok(vec![10, 20]));
            let each = async |part: Part<SimTx>, list: i64| {
                let (rows, mails) = (part.step("rows"), part.step("mails"));
                let (all, again) = (list..list + 4, list..list + 4);
                let (all, again) = (p.numbers(all), p.numbers(again));
                let (own, is_over) = (p.clone(), Rc::clone(&over));
                let rows = spawn_local(async move {
                    let write = async |tx: &mut SimTx, items: &[i64]| {
                        if is_over.get() {
                            own.sim().put("late", list, "written");
                        }
                        for n in items {
                            tx.insert("rows", *n, list).await?;
                        }
                        own.point("written").await
                    };
                    rows.read(all).chunks(2).write(write).await
                });
                let (own, is_over) = (p.clone(), Rc::clone(&over));
                let mails = spawn_local(async move {
                    let send = async |items: &[i64], again| {
                        if is_over.get() {
                            own.sim().put("late", list, "sent");
                        }
                        own.deliver(items, again).await
                    };
                    mails.read(again).chunks(2).send(Doubt::Resend, send).await
                });
                tokio::try_join!(ended(rows), ended(mails))?;
                Ok(())
            };
            lists.each(2, each).await?;
            Ok(())
        };
        let report = p.job(Job::new("tasks", "1"), work).await;
        over.set(true);
        report
    };
    let both = async {
        let is_stopped = |e: &Error| e.kind() == ErrorKind::Stopped;
        let mut report = start().await;
        if report.as_ref().is_err_and(|e| !is_stopped(e)) {
            report = start().await;
        }
        // So that what was left behind has the time to go on. A process that was asked to stop ends at once.
        if !report.as_ref().is_err_and(is_stopped) {
            sleep(Duration::from_secs(100)).await;
        }
        report
    };
    LocalSet::new().run_until(both).await
}

fn is_nothing_called_late(sim: &Sim, _: &Case) {
    assert_eq!(sim.rows("late"), [], "called after the end of its start");
    let all = [10, 11, 12, 13, 20, 21, 22, 23];
    let mut rows = sim.keys("rows");
    rows.sort();
    assert_eq!(rows, all);
    for n in all {
        let sent: Vec<_> = sim.sent().into_iter().filter(|s| s.item == n).collect();
        assert!(!sent.is_empty(), "{n} was never sent");
        let first = sent.iter().filter(|s| !s.again).count();
        assert!(first <= 1, "{n} was sent twice as if for the first time");
    }
}

fn explore_tasks(processes: usize) {
    let explorer = Explorer::new(tasks, is_nothing_called_late).faults(without_failover());
    explorer.processes(processes).run();
}

#[test]
fn steps_in_tasks_that_are_left_behind() {
    explore_tasks(1);
}

#[test]
fn steps_in_tasks_that_are_left_behind_by_two_processes() {
    explore_tasks(2);
}

// ----- inside of each other -----

/// A step can run another job. The compiler follows only so many types inside of each other, and here it must not come to that, or a program
/// needs a setting for it that nobody knows.
#[tokio::test(start_paused = true)]
async fn jobs_can_be_inside_of_the_steps_of_jobs() {
    let sim = Sim::new(1);
    let p = sim.process("a");
    async fn insert(cx: Cx<SimTx>, n: i64) -> Result<()> {
        let insert = async |tx: &mut SimTx| tx.insert("rows", n, "").await;
        Ok(cx.step("insert").tx(insert).await?)
    }
    let first = async |cx: Cx<SimTx>| {
        let run = async |_| {
            let second = async |cx: Cx<SimTx>| {
                let run = async |_| {
                    let third = async |cx: Cx<SimTx>| {
                        let run = async |_| {
                            let fourth = async |cx: Cx<SimTx>| insert(cx, 4).await;
                            Ok(p.job(Job::new("fourth", 1), fourth).await.map(drop)?)
                        };
                        cx.step("next").run(run).await?;
                        insert(cx, 3).await
                    };
                    Ok(p.job(Job::new("third", 1), third).await.map(drop)?)
                };
                cx.step("next").run(run).await?;
                insert(cx, 2).await
            };
            Ok(p.job(Job::new("second", 1), second).await.map(drop)?)
        };
        cx.step("next").run(run).await?;
        insert(cx, 1).await
    };
    let report = p.job(Job::new("first", 1), first).await.unwrap();
    assert!(!report.already_completed);
    assert_eq!(sim.keys("rows"), [4, 3, 2, 1]);
}

// ----- beside other work, in real time -----

/// The program has one thread, as a small server does. Its other work goes on while the job keeps a thread busy.
#[tokio::test]
async fn a_job_can_run_beside_other_work() {
    let sim = Sim::new(1);
    let p = sim.process("a");
    let numbers = p.numbers(1..=7);
    let mut job = Job::new("import", "1").spawn(&p, async move |cx: Cx<SimTx>| {
        let numbers = cx.step("load").read(numbers).chunks(3);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            std::thread::sleep(Duration::from_millis(100));
            for n in items {
                tx.insert("orders", *n, "").await?;
            }
            Ok(())
        };
        Ok(numbers.write(write).await?.written)
    });
    let mut others = 0;
    let report = loop {
        tokio::select! {
            report = &mut job => break report.unwrap(),
            () = sleep(Duration::from_millis(10)) => others += 1,
        }
    };
    assert_eq!((report.value, sim.keys("orders").len()), (7, 7));
    assert!(others >= 15, "only {others}");
}

/// The program can ask the job to stop, and so can the signal that the job was given.
#[tokio::test]
async fn a_job_beside_other_work_can_be_stopped() {
    for by_signal in [false, true] {
        let sim = Sim::new(1);
        let (signal, asked) = tokio::sync::oneshot::channel::<()>();
        let job = Job::new("job", "1").stop_on(async {
            asked.await.expect("it is sent, or kept until the end");
        });
        let p = sim.process("a");
        let numbers = p.numbers(1..=10_000);
        let job = job.spawn(&p, async move |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(numbers).chunks(1);
            Ok(numbers.write(async |_, _| Ok(())).await?.written)
        });
        sleep(Duration::from_millis(50)).await;
        assert!(!sim.completed());
        match by_signal {
            true => signal.send(()).unwrap(),
            false => job.stop(),
        }
        assert_eq!(job.await.unwrap_err().kind(), ErrorKind::Stopped);
    }
}

/// Nobody waits for the job any more, so nobody can stop it. It goes on.
#[tokio::test]
async fn a_job_goes_on_if_nobody_waits_for_it() {
    let sim = Sim::new(1);
    let job = Job::new("job", "1").spawn(&sim.process("a"), async |cx: Cx<SimTx>| {
        let nap = async |_| {
            sleep(Duration::from_millis(50)).await;
            Ok(())
        };
        Ok(cx.step("nap").run(nap).await?)
    });
    drop(job);
    while !sim.completed() {
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
#[should_panic(expected = "something is broken")]
async fn a_panic_in_a_job_beside_other_work_is_heard_of() {
    let sim = Sim::new(1);
    let job = Job::new("job", "1").spawn(&sim.process("a"), async |cx: Cx<SimTx>| {
        let step = cx
            .step("step")
            .run(async |_| -> Result<()> { panic!("something is broken") });
        Ok(step.await?)
    });
    let _ = job.await;
}

/// The runtime has room for one blocking call at a time. The job makes one outside of its steps and waits for it, so it cannot be one of
/// these itself.
#[test]
fn a_job_beside_other_work_leaves_the_blocking_threads_alone() {
    let (send, receive) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let ended = runtime.block_on(async {
            let sim = Sim::new(1);
            let job = Job::new("job", "1").spawn(&sim.process("a"), async |cx: Cx<SimTx>| {
                let input = tokio::task::spawn_blocking(|| 7).await?;
                cx.step("step").run(async |_| Ok(())).await?;
                Ok(input)
            });
            job.await.map(|report| report.value).ok()
        });
        let _ = send.send(ended);
    });
    let ended = receive.recv_timeout(Duration::from_secs(30));
    assert_eq!(ended, Ok(Some(7)), "what the job has returned");
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! {
        items_that_are_set_aside
        items_that_are_set_aside_by_two_processes
    }
}
