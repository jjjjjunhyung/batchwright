//! What a start says at its end about the whole run: the rule R33.

use batchwright::store::{Counts, Store};
use batchwright::{Cx, Doubt, Error, Job, Part, Report, Result};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use std::time::Duration;
use tokio::time::sleep;

const SECOND: Duration = Duration::from_secs(1);

fn four(counts: Counts) -> [u64; 4] {
    [
        counts.read,
        counts.written,
        counts.rejected,
        counts.in_doubt,
    ]
}

async fn write(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// The first step sets one item aside. Two mails stay in doubt if the process dies while it sends them. The job goes on without the prices,
/// and without the last step in one of two files.
async fn import(p: Process) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let load = cx
            .step("load")
            .read(p.numbers(1..=7))
            .chunks(3)
            .max_rejects(1);
        let load = load.map(async |n| match n {
            5 => Err("5 is broken".into()),
            n => Ok(n),
        });
        load.write(write).await?;
        let mails = cx.step("mails").read(p.numbers(1..=4)).chunks(2);
        let mails = mails.send(Doubt::Record, async |items, again| {
            p.deliver(items, again).await
        });
        mails.await?;
        let prices = cx
            .step("prices")
            .run(async |_| Err::<(), _>("there is\nno file".into()));
        if let Err(e) = prices.await {
            cx.go_on_without(e).await?;
        }
        let files = cx.step("files").parts(async || Ok(vec![10, 20]));
        let each = async |part: Part<SimTx>, n: i64| {
            let rows = part.step("rows").read(p.numbers(n + 1..=n + 3));
            rows.write(write).await?;
            let last = part.step("last");
            let last = last.tx(async |_| match n {
                20 => Err("it is the last one".into()),
                _ => Ok(()),
            });
            if let Err(e) = last.await {
                cx.go_on_without(e).await?;
            }
            Ok(())
        };
        files.each(1, each).await?;
        Ok(())
    };
    p.job(Job::new("import", "1"), work).await
}

/// The first process dies after it has sent something, and the next one goes on. So that one has not done everything itself, but its report
/// has all of it, and so has the one of a start that comes later and of a process that was there at the same time.
#[tokio::test(start_paused = true)]
async fn r33_the_report_has_what_was_done_in_the_whole_run() {
    let sim = Sim::new(1);
    let first = sim.process("a").on("deliver", 1, Fault::DieAfter);
    assert!(first.start(import).await.died());
    let (second, third) = (sim.process("b"), sim.process("c"));
    let later = async {
        sleep(SECOND).await;
        third.start(import).await
    };
    let (second, third) = tokio::join!(second.start(import), later);
    let after = sim.process("d").start(import).await;
    let info = sim.find("import", "1").await.unwrap().unwrap();
    assert_eq!((four(info.counts), info.left_out), ([17, 14, 1, 2], 2));
    for (end, already) in [(second, false), (third, false), (after, true)] {
        let report = end.ok();
        assert_eq!(report.already_completed, already);
        assert_eq!(report.counts, info.counts, "{report:?}");
        assert_eq!((report.left_out, report.is_clean()), (2, false));
        let load = report.step("load").expect("it is there");
        assert_eq!((&*load.name, four(load.counts)), ("load", [7, 6, 1, 0]));
        let prices = report.step("prices").expect("it is there");
        assert!(prices.failure.is_some());
        assert!(report.step("loa").is_none() && report.step("rows").is_none());
    }
}

/// A single thing that was left out is enough, wherever it was.
#[tokio::test(start_paused = true)]
async fn r33_a_report_is_clean_if_nothing_was_left_out() {
    let sim = Sim::new(1);
    let job = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            cx.step("load").read(p.numbers(1..=7)).write(write).await?;
            Ok(17)
        };
        p.job(Job::new("import", "1"), work).await
    };
    for already in [false, true] {
        let mut report = sim.process("p").start(job).await.ok();
        assert_eq!((report.value, report.already_completed), (17, already));
        assert_eq!((four(report.counts), report.left_out), ([7, 7, 0, 0], 0));
        assert!(report.is_clean());
        report.counts.rejected = 1;
        assert!(!report.is_clean());
        (report.counts.rejected, report.counts.in_doubt) = (0, 1);
        assert!(!report.is_clean());
        (report.counts.in_doubt, report.left_out) = (0, 1);
        assert!(!report.is_clean());
    }
}

/// A few lines for whoever looks at the output of the program.
#[tokio::test(start_paused = true)]
async fn r33_a_report_says_in_a_few_lines_what_was_done() {
    let sim = Sim::new(1);
    let first = sim.process("a").on("deliver", 1, Fault::DieAfter);
    assert!(first.start(import).await.died());
    let mut report = sim.process("b").start(import).await.ok();
    report.elapsed = Duration::from_millis(12_345);
    for (step, millis) in report.steps.iter_mut().zip([0, 250, 1_000, 62_000, 1, 1]) {
        step.elapsed = Duration::from_millis(millis);
    }
    let run = report.run;
    let text = format!(
        "run {run} is completed, in 12.3 s: 17 read, 14 written, 1 set aside, 2 in doubt, 2 steps without a result
  load: 7 read, 6 written, 1 set aside, done before
  mails: 4 read, 2 written, 2 in doubt, in 250 ms
  prices: without a result: step `prices` failed: there is no file
  files: 6 read, 6 written, in 1 min 2 s
  files[1] > last: without a result: step `files[1] > last` failed: it is the last one"
    );
    assert_eq!(report.to_string(), text);

    let after = sim.process("c").start(import).await.ok();
    let text = after.to_string();
    let first = "was completed before: 17 read, 14 written, 1 set aside, 2 in doubt, 2 steps without a result";
    assert!(text.starts_with(&format!("run {run} {first}\n")), "{text}");
    assert!(
        text.contains("\n  load: 7 read, 6 written, 1 set aside\n"),
        "{text}"
    );

    // One step for each day of a year, and none of them has read anything.
    let days = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            for day in 1..=365 {
                cx.step(format!("day \u{202e}{day}"))
                    .tx(async |_| Ok(()))
                    .await?;
            }
            Ok(())
        };
        p.job(Job::new("year", "1"), work).await
    };
    sim.process("a").start(days).await.completed();
    let text = sim.process("a").start(days).await.ok().to_string();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 22, "{text}");
    assert!(lines[0].ends_with(" was completed before"), "{text}");
    assert_eq!(lines[1], r"  day \u{202e}1: done");
    assert_eq!(lines[21], "  and 345 more");
}
