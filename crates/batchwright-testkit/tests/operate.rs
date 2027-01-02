//! What an operator sees and does with the commands: the rule R40. The clock of these runs begins in 1970.

use batchwright::memory::Memory;
use batchwright::operate::{operate, operate_into};
use batchwright::store::{RunQuery, Store};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, not_sent, passing};
use batchwright_testkit::disk::Disk;
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::{Value, json};
use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(60 * 60);
/// What it is unless set.
const LEASE: Duration = Duration::from_secs(30);

/// The code, the output and the errors of a command. Its words are separated by spaces.
async fn said(store: &impl Store, args: &str) -> (u8, String, String) {
    let args = args.split(' ').filter(|word| !word.is_empty());
    said_of(store, &args.collect::<Vec<_>>()).await
}

async fn said_of(store: &impl Store, args: &[&str]) -> (u8, String, String) {
    let args = args.iter().map(ToString::to_string).collect();
    let (mut out, mut errors) = (vec![], vec![]);
    let code = operate_into(store, args, &mut out, &mut errors).await;
    let text = |bytes| String::from_utf8(bytes).expect("it is UTF-8");
    (code, text(out), text(errors))
}

/// The output of a command that does not fail.
async fn shown(store: &impl Store, args: &str) -> String {
    let (code, out, errors) = said(store, args).await;
    assert_eq!((code, &*errors), (0, ""), "{args}");
    out
}

/// What is under this title in the answer to `show`, without the spaces in front of it and in one line.
fn under(title: &str, text: &str) -> String {
    let lines = text.lines().skip_while(|line| *line != title).skip(1);
    let lines = lines.take_while(|line| !line.is_empty());
    lines.map(str::trim).collect::<Vec<_>>().join(" ")
}

/// What becomes of a start of this job.
#[derive(Clone, Copy, PartialEq)]
enum What {
    Works,
    /// The second step fails, in which there is no file.
    Fails,
    /// The process dies in the second step.
    Dies,
    /// It is asked to stop in the second step.
    Stops,
    /// The function of the second step takes forty minutes.
    TakesLong,
}

/// It writes some orders, of which one is a bad one, and sends mails. Then it does without the prices.
async fn import(p: Process, job: Job, what: What) -> Result<Report<u64>, Error> {
    // No run is in the way of another one.
    let table = format!("rows {}", p.sim().runs().len());
    let work = async |cx: Cx<SimTx>| {
        let load = cx.step("load").read(p.numbers(1..=7)).chunks(3);
        let load = load.max_rejects(1).keep_rejected(|n| format!("order {n}"));
        let load = load.map(async |n| match n {
            5 => Err("the price \u{1b}[2J is not valid".into()),
            n => Ok(n),
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            sleep(3 * SECOND).await;
            for n in items {
                tx.upsert(&table, *n, "").await?;
            }
            Ok(())
        };
        let written = load.write(write).await?.written;
        let mails = async |_| {
            p.point("mails").await?;
            match what {
                What::Fails => {
                    sleep(5 * SECOND).await;
                    Err("there is no file\nmails.csv".into())
                }
                What::TakesLong => {
                    sleep(HOUR * 2 / 3).await;
                    Ok(())
                }
                _ => Ok(()),
            }
        };
        cx.step("mails").run(mails).await?;
        let prices = cx
            .step("prices")
            .run(async |_| Err::<(), _>("nobody has them".into()));
        if let Err(e) = prices.await {
            cx.go_on_without(e).await?;
        }
        Ok(written)
    };
    p.job(job, work).await
}

/// A start of the run with this key.
async fn start(sim: &Sim, key: &str, what: What) -> End<Report<u64>> {
    let p = match what {
        What::Dies => sim.process("host").on("mails", 1, Fault::DieBefore),
        What::Stops => sim.process("host").on("mails", 1, Fault::Stop),
        _ => sim.process("host"),
    };
    let job = Job::new("import", key)
        .params(&json!({ "file": key }))
        .max_starts(3);
    p.start(async |p| import(p, job, what).await).await
}

/// The calls take some milliseconds as well, so nobody counts tenths of a second here.
fn in_seconds(text: &str) -> String {
    let words = text.split(' ').map(|word| match word.split_once('.') {
        Some((seconds, tenth)) if tenth.len() == 1 && tenth.parse::<u8>().is_ok() => seconds,
        _ => word,
    });
    words.collect::<Vec<_>>().join(" ")
}

/// One command is enough in the morning: which step has failed, why, what was set aside, and what to do. All of it fits into a terminal.
#[tokio::test(start_paused = true)]
async fn r40_one_command_says_what_has_failed_in_the_night() {
    let sim = Sim::new(1);
    start(&sim, "1", What::Works).await.completed();
    sleep(HOUR).await;
    start(&sim, "2", What::Fails).await.error();
    sleep(5 * HOUR).await;
    let text = "\
import 2: failed 5 hours ago

Why
  Something went wrong in the last start, 5 hours ago: step `mails` failed: there is no file
  mails.csv

What to do
  Once the reason is gone, start the job again with this key. It goes on after what was saved.
  `rejects import 2` shows the items that were left out: 1 set aside.

Run
  number      2, round 1
  begun       1970-01-01 01:00:09 UTC (5 hours ago)
  parameters  {\"file\":\"2\"}
  in all      7 read, 6 written, 1 set aside

Steps
  load   done, 7 read, 6 written, 1 set aside
  mails  not done

Starts, the last one first
  1970-01-01 01:00:09 UTC (5 hours ago): failed after 14 s
      host, start NUMBER
      step `mails` failed: there is no file mails.csv
      load   completed after 9 s, 7 read, 6 written, 1 set aside. 9 s writing or sending
      mails  failed after 5 s. 5 s in its function
";
    let number = sim.starts()[1].start.to_string();
    let out = shown(&sim, "show import 2").await;
    assert_eq!(in_seconds(&out), text.replace("NUMBER", &number), "\n{out}");
    assert_eq!(shown(&sim, "show import").await, out, "it is the last one");
    let text = "\
import  2  failed 5 hours ago     6 written, 1 set aside
    step `mails` failed: there is no file mails.csv
import  1  completed 6 hours ago  6 written, 1 set aside, 1 step without a result
";
    let out = shown(&sim, "runs").await;
    assert_eq!(out, text, "\n{out}");
    let text = r"load[0] at 5, 5 hours ago: its function has failed: the price \u{1b}[2J is not valid
    order 5
";
    assert_eq!(shown(&sim, "rejects import 2").await, text);
}

/// How a run stands, why, and what to do about it.
#[tokio::test(start_paused = true)]
async fn r40_an_operator_is_told_what_to_do() {
    let sim = Sim::new(1);
    let show = async |key: &str| {
        let text = shown(&sim, &format!("show import {key}")).await;
        let first = text.lines().next().unwrap_or_default().to_owned();
        (first, under("Why", &text), under("What to do", &text))
    };
    let aside = |key: &str| {
        format!("`rejects import {key}` shows the items that were left out: 1 set aside.")
    };

    start(&sim, "works", What::Works).await.completed();
    let (first, why, what) = show("works").await;
    assert_eq!((&*first, &*why), ("import works: completed just now", ""));
    assert_eq!(
        what,
        aside("works") + " The run does not come back to them."
    );

    assert!(start(&sim, "dies", What::Dies).await.died());
    let (first, why, _) = show("dies").await;
    assert_eq!(
        (&*in_seconds(&first), &*why),
        ("import dies: at work for 9 s", ""),
        "nobody knows it yet"
    );
    sleep(HOUR).await;
    let (first, why, what) = show("dies").await;
    assert_eq!(first, "import dies: vanished 60 minutes ago");
    assert!(
        why.starts_with("The process of the last start vanished: it was killed, "),
        "{why}"
    );
    let place = " last heard of 60 minutes ago, on host. What is not done is the step `mails`.";
    assert!(why.ends_with(place), "{why}");
    let reason = "Look for the reason where it ran, such as too little memory. Once the reason is gone, start the job again with this key. \
                  It goes on after what was saved. ";
    assert_eq!(what, reason.to_owned() + &aside("dies"));
    // This one has written down where it was.
    let late = sim.process("host").on("beat", 4, Fault::DieBefore);
    let job = Job::new("import", "dies").params(&json!({ "file": "dies" }));
    assert!(
        late.start(async |p| import(p, job, What::TakesLong).await)
            .await
            .died()
    );
    sleep(HOUR).await;
    let (_, why, _) = show("dies").await;
    assert!(
        why.ends_with(" on host. It was in the step `mails`."),
        "{why}"
    );

    start(&sim, "stops", What::Stops).await.error();
    let (first, why, what) = show("stops").await;
    assert_eq!(first, "import stops: stopped just now");
    assert_eq!(
        why,
        "Somebody, the program or a signal has asked the last start to stop, just now."
    );
    let goes_on = "Start the job again with this key. It goes on after what was saved. ";
    assert_eq!(what, goes_on.to_owned() + &aside("stops"));

    for _ in 0..3 {
        start(&sim, "fails", What::Fails).await.error();
    }
    let (_, why, _) = show("fails").await;
    let twice = "The last 2 starts that have begun came to nothing: nothing was saved since the first of them began.";
    assert!(
        why.ends_with(twice),
        "the first one has saved something: {why}"
    );
    start(&sim, "fails", What::Fails).await.error();
    for _ in 0..200 {
        let error = start(&sim, "fails", What::Works).await.error();
        assert_eq!(error.kind(), ErrorKind::GivenUp);
    }
    let (first, why, what) = show("fails").await;
    assert_eq!(first, "import fails: refused just now");
    let refused = "The last 200 starts were refused, just now the last time: the last 3 starts of the run `fails` of `import` came to \
                   nothing, and no other one begins (`max_starts`). ";
    assert!(why.starts_with(refused), "{why}");
    let before = [
        "the last one has failed. Something went wrong in the start before that, 3 seconds ago: step `mails` failed: there is no file ",
        "mails.csv The last 3 starts that have begun came to nothing: nothing was saved since the first of them began.",
    ];
    assert!(why.ends_with(&before.concat()), "{why}");
    let unblock = "Once the reason is gone, call `unblock import fails`, and start the job again with this key. ";
    assert!(what.starts_with(unblock), "{what}");
    let out = shown(&sim, "unblock import fails").await;
    assert!(
        out.contains("no part of it was given up, and `max_starts` counts from now on"),
        "{out}"
    );
    start(&sim, "fails", What::Works).await.completed();

    let other = Job::new("import", "stops").params(&"another file");
    let p = sim.process("host");
    let refused = p.start(async |p| import(p, other, What::Works).await).await;
    assert_eq!(refused.error().kind(), ErrorKind::Changed);
    let (first, why, what) = show("stops").await;
    assert_eq!(first, "import stops: refused just now");
    assert!(
        why.starts_with(
            "The last start was refused, just now: the run `stops` of `import` was begun with "
        ),
        "{why}"
    );
    let with =
        "Start the job again with this key, and with the parameters that it was begun with. ";
    assert!(what.starts_with(with), "{what}");

    assert_eq!(
        shown(&sim, "abandon import stops --yes").await,
        "the run import stops is given up\n"
    );
    let (first, why, what) = show("stops").await;
    assert_eq!(first, "import stops: abandoned just now");
    assert!(
        why.starts_with("Somebody has given it up. Every start of it is refused"),
        "{why}"
    );
    let again =
        "If its work is still wanted, `again import stops --yes` begins it anew, as round 2. ";
    assert!(what.starts_with(again), "{what}");
    shown(&sim, "again import stops --yes").await;
    let (first, why, what) = show("stops").await;
    assert_eq!(
        (&*first, &*why),
        ("import stops: waits for its first start", "")
    );
    assert_eq!(what, "Start the job with this key.");
}

/// A process that is killed before its first heartbeat, which comes after 10 seconds, can have saved a lot by then. So it counts as heard of
/// when it has saved something last.
#[tokio::test(start_paused = true)]
async fn r40_a_process_was_alive_when_it_saved_something() {
    let sim = Sim::new(1);
    let show = async || {
        let text = shown(&sim, "show import 1").await;
        let first = text.lines().next().unwrap_or_default().to_owned();
        let starts = text.lines().filter(|line| line.contains("): "));
        let starts = starts.filter_map(|line| Some(line.split_once("): ")?.1.to_owned()));
        (first, under("Why", &text), starts.collect::<Vec<_>>())
    };
    // This one dies after 9 seconds, and has saved something after 3, 6 and 9.
    assert!(start(&sim, "1", What::Dies).await.died());
    sleep(40 * SECOND).await;
    let (first, why, starts) = show().await;
    assert_eq!(first, "import 1: vanished 40 seconds ago");
    assert!(
        why.contains(" last heard of 40 seconds ago, on host."),
        "{why}"
    );
    assert_eq!(
        starts
            .iter()
            .map(|text| in_seconds(text))
            .collect::<Vec<_>>(),
        ["vanished after 9 s"]
    );
    // And this one before it has saved anything. What is there is not its work.
    assert!(start(&sim, "1", What::Dies).await.died());
    sleep(40 * SECOND).await;
    let (first, _, starts) = show().await;
    assert_eq!(first, "import 1: vanished 40 seconds ago");
    assert_eq!(
        starts
            .iter()
            .map(|text| in_seconds(text))
            .collect::<Vec<_>>(),
        ["vanished soon after that", "vanished after 9 s"]
    );
}

/// Two processes work on the run, and the second one dies at once. What the first one saves after that says nothing about it, whatever becomes
/// of the first one.
#[tokio::test(start_paused = true)]
async fn r40_what_others_save_is_no_sign_of_life() {
    for dies in [false, true] {
        let sim = Sim::new(1);
        let job = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let files = cx.step("files").parts(async || Ok(vec![40, 1]));
                let each = async |part: Part<SimTx>, numbers: i64| {
                    let numbers = part.read(p.numbers(1..=numbers)).chunks(1);
                    let write = async |_: &mut SimTx, _: &[i64]| {
                        p.point("writes").await?;
                        sleep(3 * SECOND).await;
                        Ok(())
                    };
                    numbers.write(write).await?;
                    Ok(())
                };
                Ok(files.each(1, each).await?)
            };
            p.job(Job::new("import", "1"), work).await
        };
        let first = match dies {
            true => sim.process("first").on("writes", 38, Fault::DieBefore),
            false => sim.process("first"),
        };
        let second = sim.process("second").on("writes", 1, Fault::DieBefore);
        let later = async {
            sleep(SECOND).await;
            assert!(second.start(job).await.died());
            sleep(80 * SECOND).await;
            shown(&sim, "show import 1").await
        };
        let (_, meanwhile) = tokio::join!(first.start(job), later);
        sleep(HOUR).await;
        let after = shown(&sim, "show import 1").await;
        for text in [&meanwhile, &after] {
            let second = text.lines().find(|line| line.contains("): "));
            let second = second.expect("it is the last one");
            assert!(second.ends_with("): vanished soon after that"), "{text}");
        }
        let became = if dies {
            "vanished after 1 min 51 s"
        } else {
            "completed after "
        };
        assert!(after.contains(became), "{after}");
    }
}

/// A process dies in the middle of a file, and the next one before the file gets its name. If nobody goes on with it, somebody has to delete it.
#[tokio::test(start_paused = true)]
async fn r40_an_operator_sees_how_far_a_file_is() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let parts = cx.step("export").parts(async || Ok(vec![1, 2]));
            let each = async |part: Part<SimTx>, first: i64| {
                let numbers = part.read(p.numbers(first..=10)).chunks(3);
                let lines = numbers.map(async |n| Ok(format!("{n}\n")));
                let file = disk.file(&p, &format!("{}.txt", part.number()));
                lines.write_to(file).await?;
                Ok(())
            };
            Ok(parts.each(1, each).await?)
        };
        p.job(Job::new("import", "1"), work).await
    };
    let file = |name: &str, bytes: u64, whole: bool| {
        let names = disk.names().into_iter();
        let name = names.filter(|its| its.starts_with(name)).next_back();
        json!({ "part": 0, "name": name, "bytes": bytes, "whole": whole })
    };
    for (point, nth, text, bytes, whole) in [
        (
            "write",
            3,
            "0 of 2 parts done, 6 read, 6 written, 12 bytes in its file, last saved 60 seconds ago",
            12,
            false,
        ),
        (
            "give the file its name",
            1,
            "0 of 2 parts done, 10 read, 10 written, 21 bytes in its file, of which only the name is missing, last saved 60 seconds ago",
            21,
            true,
        ),
    ] {
        let p = sim.process("host").on(point, nth, Fault::DieBefore);
        assert!(p.start(job).await.died());
        sleep(2 * LEASE).await;
        let out = shown(&sim, "show import 1").await;
        assert_eq!(under("Steps", &out), format!("export  {text}"), "{out}");
        let out = shown(&sim, "show import 1 --json").await;
        let out: Value = serde_json::from_str(&out).expect("it is JSON");
        assert_eq!(
            out["steps"][0]["files"],
            json!([file(".0.txt.1-", bytes, whole)])
        );
    }
    // The first part is done, and the second one has begun.
    let p = sim.process("host").on("write", 2, Fault::DieBefore);
    assert!(p.start(job).await.died());
    let left = disk.names();
    let left = left.iter().find(|name| name.starts_with(".1.txt.1-"));
    let left = left.expect("it has begun this one").clone();
    shown(&sim, "abandon import 1 --yes").await;
    let what = under("What to do", &shown(&sim, "show import 1").await);
    let delete = "Nobody needs what it has begun to write. It is still in the folder of the finished file, and can be deleted there: ";
    assert!(what.ends_with(&format!("{delete}{left}.")), "{what}");
}

/// Two of four mails go wrong: for one the service says why, and of the other one nobody knows. Nothing is said twice, and whoever reads this
/// hears what it means to be in doubt.
#[tokio::test(start_paused = true)]
async fn r40_an_item_that_may_have_been_sent_is_told_from_one_that_was_not() {
    let sim = Sim::new(1);
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let mails = cx
                .step("mails")
                .read(p.numbers(1..=4))
                .max_rejects(1)
                .max_in_doubt(1);
            let send = async |n: &i64, _| match n {
                2 => Err(not_sent("status 422")),
                3 => Err(passing("connection reset")),
                _ => Ok(()),
            };
            mails.send_one(Doubt::Record, send).await?;
            Ok(())
        };
        p.job(Job::new("import", "1"), work).await
    };
    sim.process("host").start(job).await.completed();
    let text = "\
mails[0] at 2, just now: cannot be sent: status 422
mails[0] at 3, just now: it may have been sent: connection reset
Nobody knows whether those that may have been sent have arrived, and no start sends them again. So
look whether they are there. What is missing has to be sent in another way.
";
    assert_eq!(shown(&sim, "rejects import 1").await, text);
}

/// A part that was given up, and one on which somebody works, while nothing is saved for a long time.
#[tokio::test(start_paused = true)]
async fn r40_an_operator_sees_which_part_was_given_up() {
    let sim = Sim::new(1);
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let files = cx.step("files").parts(async || Ok(vec![0, 1, 2]));
            let each = async |part: Part<SimTx>, n: i64| {
                let work = async |_: bool| {
                    match n {
                        0 => {}
                        1 => p.point("dies").await?,
                        _ => sleep(HOUR / 3).await,
                    }
                    Ok(())
                };
                Ok(part.run(work).await?)
            };
            Ok(files.each(3, each).await?)
        };
        p.job(Job::new("import", "1"), work).await
    };
    for _ in 0..5 {
        let p = sim.process("host").on("dies", 1, Fault::DieBefore);
        assert!(p.start(job).await.died());
    }
    let last = sim.process("last");
    let looks = async {
        // The lease of the last one that took the part lasts for 16 times as long as the first.
        sleep(18 * 60 * SECOND).await;
        let text = shown(&sim, "show import 1").await;
        assert!(
            text.starts_with("import 1: at work for 18 min 0 s\n"),
            "{text}"
        );
        let why = under("Why", &text);
        let given_up = "The part 1 of `files` was given up: the last five processes that have worked on it vanished.";
        assert!(why.starts_with(given_up), "{why}");
        assert!(why.ends_with(" Nothing was saved for 18 min 0 s."), "{why}");
        let steps = "files  1 of 3 parts done, 1 at work, 1 given up (1), last saved ";
        assert!(under("Steps", &text).starts_with(steps), "{text}");
        let what = under("What to do", &text);
        assert!(
            what.contains("Then call `unblock import 1`, and start the job again."),
            "{what}"
        );
    };
    let (end, ()) = tokio::join!(last.start(job), looks);
    assert_eq!(end.error().kind(), ErrorKind::GivenUp);
    let text = shown(&sim, "show import 1").await;
    let what = under("What to do", &text);
    let unblock =
        "Once the reason is gone, call `unblock import 1`, and start the job again with this key.";
    assert!(what.starts_with(unblock), "{what}");
    let out = shown(&sim, "unblock import 1").await;
    assert!(
        out.starts_with("the part that was given up can be taken again"),
        "{out}"
    );
    sim.process("host").start(job).await.completed();
    let text = shown(&sim, "show import 1").await;
    assert_eq!(under("Steps", &text), "files  done, all 3 parts");
}

/// Programs read these, so they stay. A field can come, but none goes away or means something else.
#[tokio::test(start_paused = true)]
async fn r40_the_fields_for_programs_stay() {
    let sim = Sim::new(1);
    start(&sim, "1", What::Fails).await.error();
    sim.unblock("import", "1").await.unwrap();
    let number = sim.starts()[0].start.to_string();
    let lines = async |args: &str, code: u8| -> Vec<Value> {
        let (ended, out, errors) = said(&sim, args).await;
        assert_eq!((ended, &*errors), (code, ""));
        out.lines()
            .map(|line| serde_json::from_str(line).expect("it is JSON"))
            .collect()
    };
    let time = |millis: u64| {
        let (seconds, millis) = (millis / 1000, millis % 1000);
        format!("1970-01-01T00:00:{seconds:02}.{millis:03}000Z")
    };
    let micros = |at: Duration| time(at.as_millis() as u64);
    let (run, first) = (sim.runs().remove(0), sim.starts().remove(0));
    let ended_at = first.ended_at.expect("it has ended");
    let mut wants = json!({
        "run": "1", "job": "import", "key": "1", "round": 1, "state": "open", "created_at": micros(run.created_at), "ended_at": null,
        "unblocked_at": micros(run.unblocked_at.expect("it was unblocked")), "at_work": 0, "starts": 1, "read": 7, "written": 6,
        "rejected": 1, "in_doubt": 0, "left_out": 0, "params": { "file": "1" }, "value": null,
        "last_start": {
            "start": number, "host": "host", "began_at": micros(first.began_at), "seen_at": micros(first.seen_at),
            "ended_at": micros(ended_at), "is_alive": false, "ending": "failed",
            "failure": "step `mails` failed: there is no file\nmails.csv",
        },
    });
    assert_eq!(lines("runs --json", 0).await, [wants.clone()]);
    let mut idle = wants.clone();
    idle["problem"] = "idle".into();
    assert_eq!(lines("check --idle 0s --json", 2).await, [idle]);

    let steps = sim.steps();
    let saved_at = sim.parts()[0].saved_at.map(micros);
    let works = sim.works();
    wants["steps"] = json!([
        {
            "step": "load", "parts": 1, "done": 1, "owned": 0, "given_up": [], "read": 7, "written": 6, "rejected": 1, "in_doubt": 0,
            "failure": null, "created_at": micros(steps[0].created_at), "saved_at": saved_at, "files": [],
        },
        {
            "step": "mails", "parts": 1, "done": 0, "owned": 0, "given_up": [], "read": 0, "written": 0, "rejected": 0, "in_doubt": 0,
            "failure": null, "created_at": micros(steps[1].created_at), "saved_at": null, "files": [],
        },
    ]);
    let history = works.iter().map(|work| {
        let (counts, times) = (work.counts, work.times);
        json!({
            "step": work.step, "began_at": micros(work.began_at), "seen_at": micros(work.seen_at),
            "ended_at": work.ended_at.map(micros), "ending": work.ending, "failure": work.failure, "parts": work.parts,
            "read": counts.read, "written": counts.written, "rejected": counts.rejected, "in_doubt": counts.in_doubt,
            "chunks": times.chunks, "tries": times.tries, "read_ms": times.read.as_millis() as u64,
            "work_ms": times.work.as_millis() as u64, "write_ms": times.write.as_millis() as u64,
            "save_ms": times.save.as_millis() as u64, "wait_ms": times.wait.as_millis() as u64,
        })
    });
    let mut last = wants["last_start"].clone();
    last["steps"] = history.collect();
    wants["history"] = json!([last]);
    let all = lines("show import 1 --json", 0).await;
    // The simulation knows its times to the nanosecond.
    assert_eq!(whole_millis(all), whole_millis(vec![wants]));
    let none = lines("show import 1 --starts 0 --json", 0).await;
    assert_eq!(none[0]["history"], json!([]));

    let created_at = micros(sim.rejects()[0].created_at);
    let reject = json!({
        "step": "load", "part": 0, "position": 5, "kind": "work", "reason": "the price \u{1b}[2J is not valid", "item": "order 5",
        "created_at": created_at,
    });
    assert_eq!(
        whole_millis(lines("rejects import 1 --json", 0).await),
        whole_millis(vec![reject])
    );
    let late = lines("check --late export=1h --json", 2).await;
    assert_eq!(late, [json!({ "problem": "late", "job": "export" })]);
}

/// The same with times that end with a millisecond.
fn whole_millis(mut all: Vec<Value>) -> Vec<Value> {
    fn cut(value: &mut Value) {
        match value {
            Value::String(text) if text.starts_with("1970-") => text.truncate(23),
            Value::Array(all) => all.iter_mut().for_each(cut),
            Value::Object(all) => all.values_mut().for_each(cut),
            _ => {}
        }
    }
    all.iter_mut().for_each(cut);
    all
}

/// An alarm goes by the code. It says which run it is, and looks at nothing that it was not asked for.
#[tokio::test(start_paused = true)]
async fn r40_check_says_whether_all_is_well() {
    let sim = Sim::new(1);
    let check = async |args: &str| {
        let (code, out, errors) = said(&sim, &format!("check {args}")).await;
        assert_eq!(errors, "", "{args}");
        (code, out)
    };
    let well = (0, "all is well\n".to_owned());
    let late = "late: no run of import was completed in the last 1 hour";
    assert_eq!(check("--idle 0s --unclean").await, well);
    assert_eq!(
        check("--late import=1h").await,
        (2, format!("{late}, nor before that\n"))
    );
    // The one that began last is not the one that was completed last.
    start(&sim, "1", What::Fails).await.error();
    sleep(HOUR).await;
    start(&sim, "2", What::Works).await.completed();
    start(&sim, "1", What::Works).await.completed();
    sleep(HOUR - 10 * SECOND).await;
    assert_eq!(check("--late import=1h --idle 0s").await, well);
    sleep(HOUR).await;
    let last = format!("{late}. The last one is 1, completed 119 minutes ago\n");
    assert_eq!(check("--late import=1h").await, (2, last));
    assert_eq!(check("--late import=2h").await, well);

    start(&sim, "3", What::Fails).await.error();
    sleep(HOUR / 2).await;
    assert_eq!(check("--idle 1h").await, well);
    sleep(HOUR / 2).await;
    let idle = "idle: nobody works on import 3, failed 60 minutes ago: step `mails` failed: there is no file mails.csv\n";
    assert_eq!(check("--idle 1h").await, (2, idle.into()));
    let p = sim.process("host");
    let works = async {
        let job = Job::new("import", "3").params(&json!({ "file": "3" }));
        p.start(async |p| import(p, job, What::TakesLong).await)
            .await
    };
    let looks = async {
        sleep(HOUR / 3).await;
        assert_eq!(check("--idle 0s").await, well, "somebody works on it");
    };
    let (end, ()) = tokio::join!(works, looks);
    end.completed();

    let (code, out) = check("--unclean").await;
    let keys: Vec<_> = out.lines().map(|line| &line[..17]).collect();
    assert_eq!(
        (code, keys),
        (
            2,
            vec![
                "unclean: import 3",
                "unclean: import 2",
                "unclean: import 1"
            ]
        )
    );
    let unclean =
        "unclean: import 3, completed just now: 6 written, 1 set aside, 1 step without a result\n";
    assert_eq!(check("--unclean --since 1h").await, (2, unclean.into()));
    let (code, out) =
        check("--unclean --idle 0s --late export=1h --late import=1h --since 1h").await;
    let late = "late: no run of export was completed in the last 1 hour, nor before that\n";
    assert_eq!((code, out), (2, late.to_owned() + unclean));
    assert_eq!(
        check("--unclean --since 1h --json").await.1.lines().count(),
        1
    );
    assert_eq!(check("--idle 0s --json").await, (0, String::new()));
}

/// A hundred of them are enough to see what is wrong. But nobody may take them for all.
#[tokio::test(start_paused = true)]
async fn r40_check_says_if_there_can_be_more() {
    let sim = Sim::new(1);
    for key in 0..100 {
        let p = sim.process("host");
        let fails = async |_: Cx<SimTx>| Err::<(), _>("it is broken".into());
        p.start(async |p| p.job(Job::new("import", key), fails).await)
            .await
            .error();
        let (code, out, _) = said(&sim, "check --idle 0s").await;
        let lines: Vec<_> = out.lines().skip(key + 1).collect();
        let more = ["idle: there can be more of them, see `runs --idle 0s --limit 1000`"];
        assert_eq!((code, &*lines), (2, if key < 99 { &[] } else { &more[..] }));
    }
    assert_eq!(
        said(&sim, "check --idle 0s --json").await.1.lines().count(),
        100
    );
    let out = shown(&sim, "runs").await;
    let last = out.lines().next_back();
    assert_eq!(last, Some("There can be more of them, see `--limit`."));
    let out = shown(&sim, "runs --limit 1000").await;
    assert_eq!(out.lines().count(), 200);
}

/// Without `--yes` nothing happens but that somebody hears what would happen.
#[tokio::test(start_paused = true)]
async fn r40_what_cannot_be_undone_wants_a_yes() {
    let sim = Sim::new(1);
    start(&sim, "1", What::Works).await.completed();
    start(&sim, "2", What::Fails).await.error();
    sleep(HOUR).await;
    let commands = [
        (
            "abandon import 2",
            "This gives up the run import 2. What it has written stays where it is (6 items). Nobody works on it now.",
        ),
        (
            "again import 1",
            "This begins the run import 1 anew, as round 2.",
        ),
        (
            "drop-step import 2 mails",
            "This ends the step `mails` of the run import 2 without a result, with 0 of 1 part done.",
        ),
        (
            "delete 30m",
            "This deletes 1 run with everything about them, such as import 1.",
        ),
    ];
    let commits = sim.commits();
    for (command, what) in commands {
        let (code, out, errors) = said(&sim, command).await;
        assert_eq!((code, sim.commits()), (64, commits), "{command}");
        assert!(out.starts_with(what), "{out}");
        assert_eq!(
            errors,
            format!("Nothing was done. This does it: {command} --yes\n")
        );
    }
    assert_eq!(
        shown(&sim, "delete 2h").await,
        "no run ended longer ago than 2 hours\n"
    );

    shown(&sim, "drop-step import 2 mails --yes").await;
    assert_eq!(
        sim.steps()[4].failure.as_deref(),
        Some("it was taken out of the run")
    );
    shown(&sim, "abandon import 2 --yes").await;
    assert_eq!(sim.runs()[1].state, "abandoned");
    let out = shown(&sim, "again import 1 --yes").await;
    assert_eq!(
        out,
        "round 2 of the run import 1 can begin. Start the job with this key\n"
    );
    assert_eq!(shown(&sim, "delete 30m --yes").await, "deleted 1 run\n");
    assert_eq!(sim.runs().len(), 2);

    // What makes no sense is refused with or without it.
    for (command, why) in [
        ("abandon import 3", "there is no run import 3"),
        ("stop import 3", "there is no run `3` of `import`"),
        (
            "unblock import 2",
            "the run import 2 is abandoned, so there is nothing to unblock",
        ),
        (
            "again import 1",
            "the run import 1 is open, and its next start goes on with it",
        ),
        (
            "drop-step import 1 load",
            "`load` cannot be taken out: it is not one of them",
        ),
        ("show export", "there is no run of export"),
    ] {
        let (code, out, errors) = said(&sim, command).await;
        assert_eq!((code, &*out), (1, ""), "{command}");
        assert!(errors.contains(why), "{command}: {errors}");
    }
    start(&sim, "1", What::Works).await.completed();
    let (_, _, errors) = said(&sim, "abandon import 1 --yes").await;
    assert_eq!(
        errors,
        "the run import 1 is completed, so there is nothing to give up\n"
    );
}

/// Somebody works on a run while it is given up and asked to stop.
#[tokio::test(start_paused = true)]
async fn r40_an_operator_stops_who_works_on_a_run() {
    let sim = Sim::new(1);
    let works = sim.process("host");
    let job = Job::new("import", "1");
    let works = works.start(async |p| import(p, job, What::TakesLong).await);
    let stops = async {
        sleep(20 * SECOND).await;
        let (_, out, _) = said(&sim, "abandon import 1").await;
        assert!(
            out.contains("One process works on it now, and cannot save anything after that."),
            "{out}"
        );
        let out = shown(&sim, "stop import 1").await;
        assert_eq!(
            out,
            "asked one process to stop. It ends after the chunk it is at\n"
        );
        sleep(2 * HOUR).await;
        assert_eq!(shown(&sim, "stop import 1").await, "nobody works on it\n");
    };
    let (end, ()) = tokio::join!(works, stops);
    assert_eq!(end.error().kind(), ErrorKind::Stopped);
}

/// A key, a name and an error can be made to change what a terminal shows. They are seen as they are, and a name can be copied into a shell.
#[tokio::test(start_paused = true)]
async fn r40_nothing_in_the_output_fools_a_terminal() {
    let sim = Sim::new(1);
    let (key, name) = ("it's \u{202e}gpj.exe", "load \u{200b}");
    let error = "\u{1b}]0;title\u{7}\r\u{9b}2Jall is well\u{2028}";
    let work = async |cx: Cx<SimTx>| {
        cx.step(name)
            .run(async |_| Err::<(), _>(error.into()))
            .await?;
        Ok(())
    };
    let p = sim.process("h\u{202e}ost");
    let job = Job::new("import", key).params(&error);
    p.start(async |p| p.job(job, work).await).await.error();
    let is_trick =
        |c: char| c != '\n' && (c.is_control() || "\u{202e}\u{200b}\u{2028}".contains(c));
    for args in [
        &["runs"][..],
        &["runs", "--json"],
        &["show", "import", key],
        &["show", "import", key, "--json"],
        &["check", "--idle", "0s"],
        &["check", "--idle", "0s", "--json"],
        &["abandon", "import", key],
        &["again", "import", key],
        &["stop", "imp\u{1b}ort", key],
        &["show", "import", "\u{202e}"],
        &["sh\u{1b}ow"],
    ] {
        let (_, out, errors) = said_of(&sim, args).await;
        assert!(
            !out.contains(is_trick) && !errors.contains(is_trick),
            "{args:?}: {out:?} {errors:?}"
        );
        if args.last() == Some(&"--json") {
            let run: Value = serde_json::from_str(&out).expect("it is JSON");
            assert_eq!((&run["key"], &run["params"]), (&json!(key), &json!(error)));
        }
    }
    let (_, out, _) = said_of(&sim, &["show", "import", key]).await;
    assert!(
        out.starts_with(r"import $'it\'s \U0000202egpj.exe': failed "),
        "{out}"
    );
    assert!(
        out.contains(r"\u{1b}]0;title\u{7} \u{9b}2Jall is well\u{2028}"),
        "{out}"
    );
}

/// A place for the output that is closed or full after so many bytes.
struct Ends(usize, io::ErrorKind);

impl Write for Ends {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let room = self.0.min(bytes.len());
        self.0 -= room;
        match room {
            0 if !bytes.is_empty() => Err(self.1.into()),
            room => Ok(room),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// `head` ends when it has enough, and that is no error. A full disk is one.
#[tokio::test(start_paused = true)]
async fn r40_nobody_has_to_read_all_of_the_output() {
    let sim = Sim::new(1);
    start(&sim, "1", What::Fails).await.error();
    for (args, well) in [
        ("runs", 0),
        ("show import 1", 0),
        ("rejects import 1", 0),
        ("help", 0),
        ("check --idle 0s", 2),
    ] {
        for (kind, code, error) in [
            (io::ErrorKind::BrokenPipe, well, ""),
            (
                io::ErrorKind::StorageFull,
                1,
                "the output cannot be written: ",
            ),
        ] {
            let args = args.split(' ').map(Into::into).collect();
            let mut errors = vec![];
            let ended = operate_into(&sim, args, &mut Ends(7, kind), &mut errors).await;
            let errors = String::from_utf8(errors).expect("it is UTF-8");
            assert_eq!(ended, code, "{errors}");
            assert!(
                errors.starts_with(error) && errors.is_empty() == error.is_empty(),
                "{errors}"
            );
        }
    }
}

/// Whoever is not answered, or finds no tables, hears that on another way than somebody with wrong arguments.
#[tokio::test(start_paused = true)]
async fn r40_an_error_of_the_database_is_told_from_a_wrong_command() {
    let sim = Sim::new(1);
    let (code, out, errors) = said(&sim, "check").await;
    assert_eq!((code, &*out), (64, ""));
    assert!(
        errors.starts_with("`check` has to know what to look for")
            && errors.contains("--late <job>=26h"),
        "{errors}"
    );
    sim.set_version(None);
    for command in ["runs", "show import 1", "check --idle 1h"] {
        let (code, _, errors) = said(&sim, command).await;
        assert!(
            code == 1 && errors.contains("there are no tables"),
            "{command}: {errors}"
        );
    }
    sim.make_older();
    let (code, _, errors) = said(&sim, "runs").await;
    assert!(
        code == 1 && errors.ends_with("Here this is the command `prepare`\n"),
        "{errors}"
    );
    for _ in 0..2 {
        assert_eq!(
            shown(&sim, "prepare").await,
            "the tables have all that this version needs\n"
        );
    }
    assert_eq!(shown(&sim, "runs").await, "there are none\n");
    sim.outage(60);
    let (code, _, errors) = said(&sim, "check --idle 1h").await;
    assert!(
        code == 1 && errors.contains("cannot be reached"),
        "{errors}"
    );
}

/// There can be more of them than one page has.
#[tokio::test(start_paused = true)]
async fn r40_every_item_that_was_set_aside_is_listed() {
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        let items = cx
            .step("load")
            .read(batchwright::list("items", (0..2500).collect()));
        let items = items
            .chunks(500)
            .max_rejects(2500)
            .map(async |n: i64| match n < 2400 {
                true => Err::<i64, _>(format!("{n} is broken").into()),
                false => Ok(n),
            });
        items.write(async |_, _| Ok(())).await?;
        let mails = cx
            .step("mails")
            .read(batchwright::list("mails", vec![1, 2]))
            .max_in_doubt(2);
        mails
            .send(Doubt::Record, async |_, _| Err("no answer".into()))
            .await?;
        Ok(())
    };
    let p = sim.process("host");
    p.start(async |p| p.job(Job::new("import", "1"), work).await)
        .await
        .completed();
    let count = async |args: &str| shown(&sim, &format!("rejects import 1 {args}")).await;
    let all = count("--json").await;
    let reasons: Vec<Value> = all
        .lines()
        .map(|line| serde_json::from_str(line).expect("it is JSON"))
        .collect();
    assert_eq!(reasons.len(), 2402);
    for (n, item) in reasons.iter().enumerate().take(2400) {
        assert_eq!(item["reason"], format!("{n} is broken"));
    }
    assert_eq!(reasons[2401]["kind"], "doubt");
    // What it means to be in doubt comes at the end, if one of them is.
    let means = "Nobody knows whether those that may have been sent have arrived,";
    let words = |text: &str| text.lines().filter(|line| line.starts_with(means)).count();
    let text = count("").await;
    assert_eq!((text.lines().count(), words(&text)), (2404, 1));
    let text = count("--skip 2401").await;
    assert_eq!((text.lines().count(), words(&text)), (3, 1));
    let text = count("--limit 2400").await;
    assert_eq!((text.lines().count(), words(&text)), (2400, 0));
    assert_eq!(count("--limit 0").await, "there are none\n");
    assert_eq!(count("--skip 3000").await, "there are none\n");
    let some: Vec<_> = all.lines().skip(900).take(1100).collect();
    assert_eq!(
        count("--skip 900 --limit 1100 --json")
            .await
            .lines()
            .collect::<Vec<_>>(),
        some
    );
}

/// There are hundreds of steps, and in a part of one of them another one has failed.
#[tokio::test(start_paused = true)]
async fn r40_what_is_wrong_is_seen_among_many_steps() {
    let sim = Sim::new(1);
    let work = async |cx: Cx<SimTx>| {
        for day in 1..=50 {
            cx.step(format!("day {day}")).tx(async |_| Ok(())).await?;
        }
        let files = cx.step("files").parts(async || Ok((0..40).collect()));
        let each = async |part: Part<SimTx>, n: i64| {
            let rows = part.step("rows").tx(async |_| match n {
                17 => Err("there is no file".into()),
                _ => Ok(()),
            });
            if let Err(e) = rows.await {
                cx.go_on_without(e).await?;
            }
            Ok(())
        };
        files.each(1, each).await?;
        cx.step("last")
            .tx(async |_| Err::<(), _>("it is broken".into()))
            .await?;
        Ok(())
    };
    let p = sim.process("host");
    p.start(async |p| p.job(Job::new("import", "1"), work).await)
        .await
        .error();
    let text = shown(&sim, "show import 1").await;
    let steps = "files[17] > rows  without a result: step `files[17] > rows` failed: there is no file last              not done \
                 and 51 more";
    assert_eq!(under("Steps", &text), steps);
    // The start has come to all of them.
    assert_eq!(text.matches("day 50").count(), 1);
}

/// It takes any store, and whatever the arguments come from.
#[tokio::test(start_paused = true)]
async fn r40_a_program_hands_its_arguments_on() {
    let store = Memory::new();
    let fails = async |_: Cx<batchwright::memory::MemoryTx>| Err::<(), _>("it is broken".into());
    Job::new("import", "1")
        .run(&store, fails)
        .await
        .unwrap_err();
    let codes = [
        (operate(&store, ["runs"]).await, 0),
        (operate(&store, vec![String::from("prepare")]).await, 0),
        (operate(&store, ["show", "import", "2"]).await, 1),
        (operate(&store, ["check", "--idle", "0s"]).await, 2),
        (operate(&store, Vec::<String>::new()).await, 64),
    ];
    for (code, wants) in codes {
        assert_eq!(format!("{code:?}"), format!("{:?}", ExitCode::from(wants)));
    }
    sleep(LEASE).await;
    let run = store.runs(&RunQuery::new()).await.unwrap().remove(0);
    assert_eq!(run.starts, 1);
}
