//! A signal goes to a whole program. So each test starts this file once more as a program of its own, whose jobs take their time, and kills
//! it: the rule R29.

#![cfg(unix)]

use batchwright::memory::Memory;
use batchwright::store::{RunQuery, Store};
use batchwright::{Cx, Job, Result, pages};
use batchwright_testkit::events::Events;
use std::env;
use std::future::pending;
use std::io::{BufRead, BufReader, Lines};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ChildStdout, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};
use tokio::runtime::{Builder, Runtime};
use tokio::time::sleep;

/// Names the program that `the_program` has to be.
const PROGRAM: &str = "BATCHWRIGHT_TEST_PROGRAM";

/// Another one within this time is the same signal (R29).
const SAME: Duration = Duration::from_secs(1);

// ----- The programs -----

/// Writes 50 numbers one by one, which takes 5 seconds.
async fn writes(job: Job) {
    writes_in(job, Duration::from_millis(100)).await;
}

/// The same with so much time for each of them. Says at the end how it ended, and whether the row of the start says so.
async fn writes_in(job: Job, time: Duration) {
    let store = Memory::new();
    let work = async |cx: Cx<_>| {
        let page = async |after: Option<i64>| {
            let from = after.unwrap_or(0) + 1;
            Ok((from..=50).take(10).collect::<Vec<i64>>())
        };
        let load = cx.step("load").read(pages("numbers", page, |n: &i64| *n));
        let write = async |_: &mut _, items: &[i64]| {
            if items == [1] {
                println!("at work");
            }
            sleep(time).await;
            Ok(())
        };
        load.chunks(1).write(write).await?;
        Ok(())
    };
    let how = match job.run(&store, work).await {
        Ok(_) => "Completed".into(),
        Err(e) => format!("{:?}", e.kind()),
    };
    let runs = store.runs(&RunQuery::new()).await.unwrap();
    let start = runs[0].last_start.as_ref().unwrap();
    println!("ended: {how}, {}", start.ending.is_some());
}

/// Has a function that never comes to its end.
async fn hangs(job: Job) {
    let work = async |cx: Cx<_>| {
        let hangs = async |_| {
            println!("at work");
            pending::<Result<()>>().await
        };
        Ok(cx.step("hangs").run(hangs).await?)
    };
    let ended = job.run(&Memory::new(), work).await;
    println!("ended: {ended:?}");
}

/// Not a test, but what the tests start.
#[test]
fn the_program() {
    let Ok(name) = env::var(PROGRAM) else { return };
    // Nobody has to wait for a program that should have ended long ago.
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(30));
        std::process::exit(99);
    });
    Events::print();
    let runtime = Runtime::new().unwrap();
    let job = |key: &str| Job::new("job", key).stop_on_signals();
    match &*name {
        "writes" => runtime.block_on(writes(job("1"))),
        "writes slowly" => runtime.block_on(writes_in(job("1"), Duration::from_secs(2))),
        "hangs" => runtime.block_on(hangs(job("1"))),
        "hangs for a time" => {
            let job = job("1").stop_within(Duration::from_secs(2));
            runtime.block_on(hangs(job));
        }
        // Nothing else can happen on the only thread of this runtime.
        "computes" => {
            let runtime = Builder::new_current_thread().enable_all().build();
            let work = async |cx: Cx<_>| {
                let computes = async |_| {
                    println!("at work");
                    thread::sleep(Duration::from_secs(60));
                    Ok(())
                };
                Ok(cx.step("computes").run(computes).await?)
            };
            let job = job("1");
            drop(runtime.unwrap().block_on(job.run(&Memory::new(), work)));
        }
        "two and one later" => runtime.block_on(async {
            tokio::join!(writes(job("1")), writes(job("2")));
            writes(job("3")).await;
        }),
        "another runtime" => {
            let work = async |_: Cx<_>| Ok(());
            let store = Memory::new();
            drop(runtime.block_on(job("1").run(&store, work)));
            drop(runtime);
            Runtime::new().unwrap().block_on(writes(job("2")));
        }
        "done" => runtime.block_on(async {
            let work = async |_: Cx<_>| Ok(());
            drop(job("1").run(&Memory::new(), work).await);
            println!("at work");
            sleep(Duration::from_secs(60)).await;
        }),
        "dropped" => runtime.block_on(async {
            let _ = tokio::time::timeout(Duration::from_millis(300), hangs(job("1"))).await;
            println!("the job is gone");
            sleep(Duration::from_secs(60)).await;
        }),
        "one of two" => {
            let without = writes(Job::new("without", "1"));
            runtime.block_on(async {
                tokio::join!(writes(job("1")), without);
            });
        }
        "without" => runtime.block_on(writes(Job::new("without", "1"))),
        "asks itself" => {
            let job = job("1").stop_on(async { sleep(Duration::from_millis(300)).await });
            runtime.block_on(writes(job));
        }
        _ => unreachable!("{name}"),
    }
}

// ----- The tests -----

struct Program {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

/// How it ended: with a code, or because of a signal. And what it has said since the last look at it.
struct Ended {
    code: Option<i32>,
    signal: Option<i32>,
    said: Vec<String>,
}

impl Program {
    fn new(name: &str) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args(["--exact", "the_program", "--nocapture"])
            .env(PROGRAM, name)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        Program { child, lines }
    }

    /// Reads until this was said so many times.
    fn says(&mut self, text: &str, times: usize) {
        let mut lines = self.lines.by_ref().map(Result::unwrap);
        for _ in 0..times {
            assert!(
                lines.any(|line| line.contains(text)),
                "it never said {text:?}"
            );
        }
    }

    /// Sends these signals, one soon after the other.
    fn gets(&self, signals: &[&str]) {
        let kill = signals
            .iter()
            .map(|signal| format!("kill -{signal} {}", self.child.id()));
        let kill = Vec::from_iter(kill).join(" && sleep 0.05 && ");
        let sent = Command::new("sh").arg("-c").arg(kill).status();
        assert!(sent.unwrap().success(), "it is gone");
    }

    fn ends(mut self) -> Ended {
        let said = self.lines.by_ref().map(Result::unwrap).collect();
        let status = self.child.wait().unwrap();
        Ended {
            code: status.code(),
            signal: status.signal(),
            said,
        }
    }
}

/// Nobody has to wait for it if a test fails.
impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Ended {
    fn count(&self, text: &str) -> usize {
        self.said.iter().filter(|line| line.contains(text)).count()
    }
}

/// The program goes on behind its job, and ends as it likes.
#[test]
fn r29_a_signal_stops_the_start() {
    for (signal, name) in [("TERM", "SIGTERM"), ("INT", "SIGINT")] {
        let mut program = Program::new("writes");
        program.says("at work", 1);
        program.gets(&[signal]);
        let end = program.ends();
        assert_eq!(end.code, Some(0), "{:?}", end.said);
        assert_eq!(end.count("ended: Stopped, true"), 1, "{:?}", end.said);
        let asks = format!("INFO a signal has asked this start to stop signal={name}");
        assert_eq!(end.count(&asks), 1, "{:?}", end.said);
    }
}

/// Also if a function does not let go of the only thread that the runtime of the program has.
#[test]
fn r29_the_next_signal_ends_the_program_at_once() {
    for (name, signal, code) in [("hangs", "TERM", 143), ("computes", "INT", 130)] {
        let mut program = Program::new(name);
        program.says("at work", 1);
        program.gets(&[signal]);
        thread::sleep(SAME + Duration::from_millis(300));
        let sent = Instant::now();
        program.gets(&[signal]);
        let end = program.ends();
        assert_eq!(end.code, Some(code), "{name}: {:?}", end.said);
        assert!(sent.elapsed() < Duration::from_secs(5), "{name}");
        let warning = format!(
            "WARN a signal came again, and ends the program at once signal=SIG{signal} starts=1"
        );
        assert_eq!(end.count(&warning), 1, "{:?}", end.said);
    }
}

/// `timeout` sends each signal to the program and to its group.
#[test]
fn r29_a_signal_that_is_sent_twice_is_one() {
    let mut program = Program::new("writes slowly");
    program.says("at work", 1);
    program.gets(&["TERM", "TERM"]);
    let end = program.ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    assert_eq!(end.count("ended: Stopped, true"), 1, "{:?}", end.said);
}

#[test]
fn r29_a_function_that_hangs_after_a_signal_is_cut_off() {
    let mut program = Program::new("hangs for a time");
    program.says("at work", 1);
    program.gets(&["TERM"]);
    let end = program.ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    let why = "step `hangs` did not come to an end in time, and was cut off (`stop_within`, 2s)";
    assert_eq!(end.count(why), 2, "the log and the error: {:?}", end.said);
}

#[test]
fn r29_a_signal_stops_all_starts_and_those_that_begin_later() {
    let mut program = Program::new("two and one later");
    program.says("at work", 2);
    program.gets(&["TERM"]);
    let end = program.ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    assert_eq!(end.count("ended: Stopped, true"), 3, "{:?}", end.said);
    assert_eq!(end.count("a signal has asked this start to stop"), 3);
    assert_eq!(end.count("at work"), 0, "the third one has begun");
}

/// The runtime of the program in which the first job has run is gone.
#[test]
fn r29_a_signal_finds_a_job_in_any_runtime() {
    let mut program = Program::new("another runtime");
    program.says("at work", 1);
    program.gets(&["TERM"]);
    let end = program.ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    assert_eq!(end.count("ended: Stopped, true"), 1, "{:?}", end.said);
}

/// The job is done, or its future was dropped. Nobody else would hear the signal.
#[test]
fn r29_a_signal_that_finds_no_start_ends_the_program() {
    for (name, says, signal, code) in [
        ("done", "at work", "TERM", 143),
        ("done", "at work", "INT", 130),
        ("dropped", "the job is gone", "TERM", 143),
    ] {
        let mut program = Program::new(name);
        program.says(says, 1);
        program.gets(&[signal]);
        let end = program.ends();
        assert_eq!(end.code, Some(code), "{name}: {:?}", end.said);
    }
}

#[test]
fn r29_a_job_without_the_setting_goes_on() {
    let mut program = Program::new("one of two");
    program.says("at work", 2);
    program.gets(&["TERM"]);
    let end = program.ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    assert_eq!(end.count("ended: Stopped, true"), 1, "{:?}", end.said);
    assert_eq!(end.count("ended: Completed, true"), 1, "{:?}", end.said);

    // Nobody listens, so the signal does what it always does.
    let mut program = Program::new("without");
    program.says("at work", 1);
    program.gets(&["TERM"]);
    assert_eq!(program.ends().signal, Some(15));
}

#[test]
fn r29_the_program_and_its_signals_can_both_ask() {
    let end = Program::new("asks itself").ends();
    assert_eq!(end.code, Some(0), "{:?}", end.said);
    assert_eq!(end.count("ended: Stopped, true"), 1, "{:?}", end.said);
    assert_eq!(
        end.count("INFO the program has asked this start to stop"),
        1
    );
    assert_eq!(end.count("a signal has asked"), 0);
}
