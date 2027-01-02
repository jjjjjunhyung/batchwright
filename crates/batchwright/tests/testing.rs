//! Tests of jobs whose process dies, and what such a test finds (R39).

use batchwright::Doubt::{Record, Resend};
use batchwright::memory::{Memory, MemoryTx};
use batchwright::store::{RunQuery, Store};
use batchwright::testing::{Crash, Fake, at_crash, at_every_crash, chunks};
use batchwright::{
    Counts, Cx, Error, ErrorKind, Job, OutFile, Part, Report, Result, list, not_sent, passing,
};
use batchwright_testkit::around::{Around, Hook};
use batchwright_testkit::disk::Disk;
use futures_util::FutureExt;
use serde_json::json;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// What a job in the memory works with.
type In = Cx<MemoryTx>;

/// The program of most tests, which starts one job.
async fn start(
    store: &Memory,
    job: impl AsyncFnOnce(In) -> Result<()>,
) -> Result<Report<()>, Error> {
    Job::new("import", 1).run(store, job).await
}

/// Writes the numbers from 1 to 5, in chunks of 2.
async fn load(cx: &In, orders: &Fake<i64>) -> Result<(), Error> {
    let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
    let write = async |tx: &mut MemoryTx, rows: &[i64]| orders.write(tx, rows).await;
    new.chunks(2).write(write).await.map(drop)
}

/// What is said of a test that does not pass.
async fn found(test: impl AsyncFn(Crash) -> Result<()>) -> String {
    said(at_every_crash(test)).await
}

async fn said<T>(test: impl Future<Output = T>) -> String {
    let tested = AssertUnwindSafe(test).catch_unwind().await;
    let panic = tested.err().expect("nothing was found");
    *panic.downcast().expect("it is a text")
}

#[track_caller]
fn has(text: &str, all: &[&str]) {
    for one in all {
        assert!(text.contains(one), "`{one}` is not in this:\n{text}");
    }
}

// The usual mistakes. A test without a crash finds none of them.

#[tokio::test(start_paused = true)]
async fn r39_finds_work_outside_of_steps() {
    let found = found(async |crash| {
        let (store, table) = (Memory::new(), Arc::new(Mutex::new(vec![])));
        let job = async |cx: In| {
            table.lock().unwrap().clear();
            let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
            let write = async |tx: &mut MemoryTx, rows: &[i64]| {
                let (table, rows) = (Arc::clone(&table), rows.to_vec());
                tx.on_commit(move || table.lock().unwrap().extend(rows));
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(*table.lock().unwrap(), [1, 2, 3, 4, 5]);
        Ok(())
    });
    let when = "the process died right after the 1st chunk of `load` was saved.";
    has(&found.await, &["left: [3, 4, 5]", when]);
}

/// Runs a job with one `run` that sends a mail, and looks whether that went out once.
async fn one_mail(mail: impl AsyncFn(&Fake<&'static str>, bool) -> Result<()>) -> String {
    let found = found(async |crash| {
        let (store, mails) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            cx.step("mail")
                .run(async |again| mail(&mails, again).await)
                .await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(mails.all(), ["a mail"]);
        Ok(())
    });
    found.await
}

#[tokio::test(start_paused = true)]
async fn r39_finds_a_run_that_ignores_again() {
    let found = one_mail(async |mails, _again| mails.send(&["a mail"]).await).await;
    let when = "the process died while the function of `mail` was at work, where it waited for the 1st time.";
    has(&found, &[r#"left: ["a mail", "a mail"]"#, when]);
}

/// It only says that the work may have been done.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_run_that_trusts_again() {
    let found = one_mail(async |mails, again| match again {
        true => Ok(()),
        false => mails.send(&["a mail"]).await,
    });
    let when = "the process died right after `mail` was begun.";
    has(&found.await, &["left: []", when]);
}

/// There is a file, but not all of it.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_run_that_takes_the_half_for_all() {
    let found = found(async |crash| {
        let (store, lines) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let export = async |again| match again && !lines.all().is_empty() {
                true => Ok(()),
                false => lines.send(&["a header", "a row"]).await,
            };
            cx.step("export").run(export).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(lines.all(), ["a header", "a row"]);
        Ok(())
    });
    let when = "the process died while the function of `export` was at work, where it waited for the 1st time.";
    has(&found.await, &[r#"left: ["a header"]"#, when]);
}

/// The same in the second of two such steps, each of which waits for something. One after the other dies in the middle.
#[tokio::test(start_paused = true)]
async fn r39_finds_the_one_of_two_that_is_careless() {
    let found = found(async |crash| {
        let (store, good, bad) = (Memory::new(), Receiver::default(), Fake::new());
        let job = async |cx: In| {
            let send = async |_| match good.all().is_empty() {
                true => good.gets(1).await,
                false => Ok(()),
            };
            cx.step("good").run(send).await?;
            let send = async |_| match bad.all().is_empty() {
                true => bad.send(&[1, 2]).await,
                false => Ok(()),
            };
            cx.step("bad").run(send).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!((good.all(), bad.all()), (vec![1], vec![1, 2]));
        Ok(())
    });
    let when = "the process died while the function of `bad` was at work, where it waited for the 1st time.";
    has(&found.await, &["left: ([1], [1])", when]);
}

#[tokio::test(start_paused = true)]
async fn r39_finds_what_is_sent_inside_of_a_transaction() {
    let found = found(async |crash| {
        let (store, orders, mails) = (Memory::new(), Fake::new(), Fake::new());
        let job = async |cx: In| {
            let new = cx.step("load").read(list("orders", vec![1, 2]));
            let write = async |tx: &mut MemoryTx, rows: &[i64]| {
                mails.send(rows).await?;
                orders.write(tx, rows).await
            };
            new.write(write).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [1, 2]);
        assert_eq!(mails.all(), [1, 2]);
        Ok(())
    });
    let when = "the process died right before the 1st chunk of `load` was saved.";
    has(&found.await, &["left: [1, 2, 1, 2]", when]);
}

/// A real one, to which a writer adds its rows.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_file_that_is_written_outside() {
    let name = format!("batchwright-r39-{}.csv", std::process::id());
    let path = std::env::temp_dir().join(name);
    let found = found(async |crash| {
        use std::io::Write;
        let _ = std::fs::remove_file(&path);
        let store = Memory::new();
        let job = async |cx: In| {
            let new = cx.step("export").read(list("orders", vec![1, 2, 3]));
            let write = async |_: &mut MemoryTx, rows: &[i64]| {
                let options = std::fs::File::options().create(true).append(true).clone();
                let mut file = options.open(&path)?;
                rows.iter().try_for_each(|row| writeln!(file, "{row}"))?;
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(std::fs::read_to_string(&path)?, "1\n2\n3\n");
        Ok(())
    });
    let found = found.await;
    let _ = std::fs::remove_file(&path);
    let when = "the process died right before the 1st chunk of `export` was saved.";
    has(&found, &[r#"left: "1\n2\n1\n2\n3\n""#, when]);
}

#[tokio::test(start_paused = true)]
async fn r39_finds_a_counter_in_memory() {
    let found = found(async |crash| {
        let (store, totals) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let total = Cell::new(0);
            let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
            let write = async |_: &mut MemoryTx, rows: &[i64]| {
                total.set(total.get() + rows.iter().sum::<i64>());
                Ok(())
            };
            new.chunks(2).write(write).await?;
            let sum = async |tx: &mut MemoryTx| totals.write(tx, &[total.get()]).await;
            cx.step("total").tx(sum).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(totals.all(), [15]);
        Ok(())
    });
    let when = "the process died right after the 1st chunk of `load` was saved.";
    has(&found.await, &["left: [12]", when]);
}

/// The next start does not call the function again, so nobody gives the variable its value.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_result_that_a_step_leaves_in_a_variable() {
    let found = found(async |crash| {
        let (store, sent) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let token = Cell::new("");
            let log_in = async |_| {
                token.set("secret");
                Ok(())
            };
            cx.step("log in").run(log_in).await?;
            cx.step("send")
                .run(async |_| sent.send(&[token.get()]).await)
                .await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert!(!sent.all().contains(&""), "sent without a token");
        Ok(())
    });
    let when = "the process died right after `log in` was saved as done.";
    has(&found.await, &["sent without a token", when]);
}

/// Something that is another number in each start, as a clock is.
fn clock() -> u64 {
    static CLOCK: AtomicU64 = AtomicU64::new(0);
    CLOCK.fetch_add(1, Relaxed)
}

#[tokio::test(start_paused = true)]
async fn r39_finds_a_clock_in_the_parameters() {
    let found = found(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let program = async || {
            let job = Job::new("import", 1).params(&json!({ "now": clock() }));
            job.run(&store, async |cx| Ok(load(&cx, &orders).await?))
                .await
        };
        let _ = crash.run(program).await?;
        Ok(())
    });
    let why = "the program was started 10 times, and its job is not done: the run `1` of `import` was begun with {\"now\":";
    let when = "the process died right after the run of `import` was begun.";
    has(&found.await, &[why, when]);
}

/// So each start begins another run.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_clock_in_the_key() {
    let found = found(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let program = async || {
            let job = Job::new("import", clock());
            job.run(&store, async |cx| Ok(load(&cx, &orders).await?))
                .await
        };
        let _ = crash.run(program).await?;
        assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
        Ok(())
    });
    let when = "the process died right after the 1st chunk of `load` was saved.";
    has(&found.await, &["left: [1, 2, 1, 2, 3, 4, 5]", when]);
}

/// The crash comes to the same place, although that has another name each time. The text has the name that it had then.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_clock_in_the_name_of_a_step() {
    let found = found(async |crash| {
        let store = Memory::new();
        let job = async |cx: In| {
            let step = cx.step(format!("load {}", clock()));
            Ok(step.tx(async |_| Ok(())).await?)
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    });
    let (found, why) = (
        found.await,
        "is new to this run, but an earlier start left step ",
    );
    let step = found.split_once(why).expect("something else").1;
    let step = step.split(' ').take(2).collect::<Vec<_>>().join(" ");
    let when = format!("the process died right after {step} was added to the run.");
    has(&found, &["step `load ", &when]);
}

/// The input goes away although the step has not come to its end. No crash shows that, because after one nothing of the program goes on.
#[tokio::test(start_paused = true)]
async fn r39_finds_an_error_that_is_swallowed() {
    let found = found(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let input = RefCell::new(vec![1, 2, 3]);
        let job = async |cx: In| {
            let new = cx.step("load").read(list("orders", input.borrow().clone()));
            let write = async |tx: &mut MemoryTx, rows: &[i64]| orders.write(tx, rows).await;
            if let Err(error) = new.chunks(2).write(write).await {
                eprintln!("{error}");
            }
            input.borrow_mut().clear();
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [1, 2, 3]);
        Ok(())
    });
    let when = "the process was asked to stop right after `load` was begun.";
    has(&found.await, &["left: []", when]);
}

/// A new process has all of it again, so a crash does not show this.
#[tokio::test(start_paused = true)]
async fn r39_finds_a_writer_that_uses_up_what_it_writes() {
    let found = found(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let new = RefCell::new(vec![1, 2, 3]);
            let write = async |tx: &mut MemoryTx| orders.write(tx, &new.take()).await;
            Ok(cx.step("load").tx(write).await?)
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [1, 2, 3]);
        Ok(())
    });
    let when =
        "the database undid the transaction of `load`, and the same process did it once more.";
    has(&found.await, &["left: []", when]);
}

// Careful jobs, of every kind. In none of them is a mistake found.

/// Something outside of the database that knows what it got before, by a number that comes with it.
#[derive(Default)]
struct Receiver(RefCell<Vec<i64>>);

impl Receiver {
    /// Each call is a moment in which the process can die, before it arrives and after it.
    async fn gets(&self, number: i64) -> Result<()> {
        sleep(Duration::from_millis(50)).await;
        self.0.borrow_mut().push(number);
        sleep(Duration::from_millis(50)).await;
        Ok(())
    }

    fn all(&self) -> Vec<i64> {
        self.0.borrow().clone()
    }

    fn without_twins(&self) -> Vec<i64> {
        let all: BTreeSet<_> = self.all().into_iter().collect();
        all.into_iter().collect()
    }
}

fn sorted(fake: &Fake<i64>) -> Vec<i64> {
    let mut all = fake.all();
    all.sort_unstable();
    all
}

/// All numbers of a run that are in doubt.
async fn in_doubt(store: &Memory, run: i64) -> Result<Vec<i64>> {
    let rejects = store.rejects(run, 0, 1000).await?;
    let positions = rejects.iter().map(|reject| reject.position.as_i64());
    Ok(positions.map(|index| index.unwrap() + 1).collect())
}

#[tokio::test(start_paused = true)]
async fn r39_a_careful_writer_passes() {
    let crashes = at_every_crash(async |crash| {
        let (store, orders, totals) = (Memory::new(), Fake::new(), Fake::new());
        let job = async |cx: In| {
            load(&cx, &orders).await?;
            let sum = async |tx: &mut MemoryTx| {
                let total = orders.all().iter().sum::<i64>();
                totals.write(tx, &[total]).await?;
                Ok(total)
            };
            let total = cx.step("total").tx(sum).await?;
            assert_eq!(total, 15);
            Ok(())
        };
        let report = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
        assert_eq!(totals.all(), [15]);
        assert_eq!(report.steps[0].counts.written, 5);
        Ok(())
    });
    assert_eq!(crashes.await, 31);
}

/// Bad items of all kinds are set aside once, also if the database has to look for them.
#[tokio::test(start_paused = true)]
async fn r39_a_careful_writer_with_bad_items_passes() {
    at_every_crash(async |crash| {
        let (store, orders, each) = (Memory::new(), Fake::new(), Fake::new());
        let job = async |cx: In| {
            let new = cx
                .step("load")
                .read(list("orders", vec![1, 2, 3, 4, 5, 6, 7]));
            let new = new.chunks(3).max_rejects(1).map(async |n: i64| match n {
                4 => Err("4 is a bad one".into()),
                n => Ok(n * 10),
            });
            new.write(async |tx, rows| orders.write(tx, rows).await)
                .await?;
            let new = cx
                .step("load each")
                .read(list("orders", vec![1, 2, 3, 4, 5]));
            let write = async |tx: &mut MemoryTx, rows: &[i64]| {
                let good: Vec<_> = rows.iter().filter(|n| **n != 2).copied().collect();
                each.write(tx, &good).await?;
                let said = rows.iter().map(|n| match n {
                    2 => Err("2 is a bad one".into()),
                    _ => Ok(()),
                });
                Ok(said.collect())
            };
            new.chunks(2).max_rejects(1).write_each(write).await?;
            Ok(())
        };
        let report = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [10, 20, 30, 50, 60, 70]);
        assert_eq!(each.all(), [1, 3, 4, 5]);
        assert_eq!(store.rejects(report.run, 0, 10).await?.len(), 2);
        Ok(())
    })
    .await;
}

/// It sends again what may have been sent, and the receiver knows the numbers.
#[tokio::test(start_paused = true)]
async fn r39_a_careful_sender_that_sends_again_passes() {
    at_every_crash(async |crash| {
        let (store, [all, each, one]) = (Memory::new(), <[Receiver; 3]>::default());
        let job = async |cx: In| {
            let numbers = || list("numbers", vec![1, 2, 3, 4, 5]);
            let sends = cx.step("all").read(numbers()).chunks(2);
            let send = async |rows: &[i64], _| {
                for row in rows {
                    all.gets(*row).await?;
                }
                Ok(())
            };
            sends.send(Resend, send).await?;
            let sends = cx.step("each").read(numbers()).chunks(3);
            let send = async |rows: &[i64], _| {
                let mut said = vec![];
                for row in rows {
                    said.push(each.gets(*row).await);
                }
                Ok(said)
            };
            sends.send_each(Resend, send).await?;
            let sends = cx.step("one").read(numbers()).at_once(2);
            sends
                .send_one(Resend, async |row, _| one.gets(*row).await)
                .await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        for its in [all, each, one] {
            assert_eq!(its.without_twins(), [1, 2, 3, 4, 5]);
        }
        Ok(())
    })
    .await;
}

/// It never sends twice, and records what may have been sent.
#[tokio::test(start_paused = true)]
async fn r39_a_careful_sender_that_records_passes() {
    at_every_crash(async |crash| {
        let (store, sent, log) = (Memory::new(), Receiver::default(), Fake::new());
        let job = async |cx: In| {
            let sends = cx.step("send").read(list("numbers", vec![1, 2, 3, 4, 5]));
            let send = async |rows: &[i64], again: bool| {
                assert!(!again);
                for row in rows {
                    sent.gets(*row).await?;
                }
                Ok(())
            };
            // What the job itself keeps about them is there for each.
            let then = async |tx: &mut MemoryTx, rows: &[i64], answer: Option<&()>| {
                let rows: Vec<_> = rows.iter().map(|row| (*row, answer.is_some())).collect();
                log.write(tx, &rows).await
            };
            sends.chunks(2).send_then(Record, send, then).await?;
            Ok(())
        };
        let report = crash.run(async || start(&store, job).await).await?;
        let in_doubt = in_doubt(&store, report.run).await?;
        let noted = log.all().into_iter();
        let (sure, unsure): (Vec<_>, Vec<_>) = noted.partition(|(_, is_sent)| *is_sent);
        assert_eq!(unsure.iter().map(|(n, _)| *n).collect::<Vec<_>>(), in_doubt);
        assert_eq!(sure.len() + in_doubt.len(), 5);
        assert!(in_doubt.len() <= 2, "one chunk at most: {in_doubt:?}");
        let twice = sent.all().len() - sent.without_twins().len();
        let lost = (1..=5).filter(|n| !sent.all().contains(n) && !in_doubt.contains(n));
        assert_eq!((twice, lost.count()), (0, 0));
        Ok(())
    })
    .await;
}

/// Files that are loaded and then summed up, two of them at the same time.
#[tokio::test(start_paused = true)]
async fn r39_careful_parts_pass() {
    at_every_crash(async |crash| {
        let (store, rows, sums, mails) = (Memory::new(), Fake::new(), Fake::new(), Fake::new());
        let job = async |cx: In| {
            let parts = async || Ok(vec![10, 20, 30]);
            let each = async |part: Part<MemoryTx>, first: i64| {
                let new = list("rows", vec![first, first + 1, first + 2]);
                let new = part.step("load").read(new).chunks(2);
                new.write(async |tx, new| rows.write(tx, new).await).await?;
                let sum = async |tx: &mut MemoryTx| {
                    let its = rows.all().into_iter().filter(|row| row / 10 == first / 10);
                    sums.write(tx, &[its.sum()]).await
                };
                part.step("sum").tx(sum).await?;
                Ok(())
            };
            cx.step("files").parts(parts).each(2, each).await?;
            // The same without steps inside.
            let each = async |part: Part<MemoryTx>, first: i64| {
                let new = list("rows", vec![first + 5, first + 6, first + 7]);
                let new = part.read(new).chunks(1);
                new.write(async |tx, new| rows.write(tx, new).await).await?;
                Ok(())
            };
            cx.step("others").parts(parts).each(3, each).await?;
            let each = async |part: Part<MemoryTx>, first: i64| {
                let mail = async |again| match again && mails.all().contains(&first) {
                    true => Ok(()),
                    false => mails.send(&[first]).await,
                };
                Ok(part.run(mail).await?)
            };
            cx.step("mails").parts(parts).each(2, each).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        let all = [
            10, 11, 12, 15, 16, 17, 20, 21, 22, 25, 26, 27, 30, 31, 32, 35, 36, 37,
        ];
        assert_eq!(sorted(&rows), all);
        assert_eq!(sorted(&sums), [33, 63, 93]);
        assert_eq!(sorted(&mails), [10, 20, 30]);
        Ok(())
    })
    .await;
}

/// Files that the engine writes, two of them at the same time, and that are put together then, as in the documentation of `write_to`.
#[tokio::test(start_paused = true)]
async fn r39_careful_files_pass() {
    let shops = [10, 20, 30];
    at_every_crash(async |crash| {
        let (store, disk) = (Memory::new(), Disk::new());
        let at = |name: &str| disk.folder().join(name);
        let job = async |cx: In| {
            let parts = async || Ok(shops.to_vec());
            let each = async |part: Part<MemoryTx>, first: i64| {
                let rows = list("rows", vec![first, first + 1, first + 2]);
                let lines = part.read(rows).map(async |row| Ok(format!("{row}\n")));
                let file = OutFile::new(at(&format!("{first}.csv")));
                lines.chunks(2).write_to(file).await?;
                Ok(())
            };
            cx.step("export").parts(parts).each(2, each).await?;
            let together = async |_again| {
                let mut all = File::create(at("all.csv.new"))?;
                for first in shops {
                    io::copy(&mut File::open(at(&format!("{first}.csv")))?, &mut all)?;
                }
                all.sync_all()?;
                Ok(fs::rename(at("all.csv.new"), at("all.csv"))?)
            };
            cx.step("put together").run(together).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        let all = fs::read_to_string(at("all.csv"))?;
        assert_eq!(all, "10\n11\n12\n20\n21\n22\n30\n31\n32\n");
        // Nothing stays of what the dead one had begun.
        let names = fs::read_dir(disk.folder())?.map(|file| Ok(file?.file_name()));
        let names = names.collect::<Result<BTreeSet<_>>>()?;
        assert!(
            names.iter().eq(["10.csv", "20.csv", "30.csv", "all.csv"]),
            "{names:?}"
        );
        Ok(())
    })
    .await;
}

/// The mail has a number that the receiver knows, or the job looks whether it is there.
#[tokio::test(start_paused = true)]
async fn r39_a_careful_run_passes() {
    at_every_crash(async |crash| {
        let (store, mails, tokens) = (Memory::new(), Fake::new(), Cell::new(0));
        let job = async |cx: In| {
            let token = async || {
                tokens.set(tokens.get() + 1);
                sleep(Duration::from_secs(1)).await;
                Ok("secret")
            };
            let token = cx.each_start("token", token).await?;
            // A result of its own, which is the same in all starts.
            let now = cx.step("now").run(async |_| Ok(clock())).await?;
            let mail = (token, now);
            let send = async |again| match again && mails.all().contains(&mail) {
                true => Ok(()),
                false => mails.send(&[mail]).await,
            };
            cx.step("mail").run(send).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(mails.all().len(), 1);
        assert!((1..=2).contains(&tokens.get()));
        Ok(())
    })
    .await;
}

/// It goes on without a step that fails, in each start.
#[tokio::test(start_paused = true)]
async fn r39_a_careful_job_that_goes_on_without_a_step_passes() {
    at_every_crash(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let prices = async |_: &mut MemoryTx| Err("there are no prices today".into());
            if let Err(error) = cx.step("prices").tx::<(), _>(prices).await {
                cx.go_on_without(error).await?;
            }
            load(&cx, &orders).await?;
            Ok(())
        };
        let report = crash.run(async || start(&store, job).await).await?;
        assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
        let run = store.find("import", "1").await?.unwrap();
        assert_eq!((run.run, run.left_out), (report.run, 1));
        Ok(())
    })
    .await;
}

/// A program can start several jobs, one after the other, inside of each other, and with a thread of its own. Without a paused clock, which
/// goes on while that thread works.
#[tokio::test]
async fn r39_a_careful_program_with_several_jobs_passes() {
    let seen = RefCell::new(vec![]);
    at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let (store, orders) = (Memory::new(), Fake::new());
        let program = async || {
            let _ = start(&store, async |cx| Ok(load(&cx, &orders).await?)).await?;
            let outer = async |cx: In| {
                let inner = async |_| {
                    let job = Job::new("inner", 1);
                    let write = async |tx: &mut MemoryTx| orders.write(tx, &[6]).await;
                    let job = job.run(&store, async |cx| Ok(cx.step("six").tx(write).await?));
                    Ok(job.await.map(drop)?)
                };
                Ok(cx.step("inner").run(inner).await?)
            };
            let _ = Job::new("outer", 1).run(&store, outer).await?;
            let orders = orders.clone();
            let seven = async move |cx: In| {
                let write = async |tx: &mut MemoryTx| orders.write(tx, &[7]).await;
                Ok(cx.step("seven").tx(write).await?)
            };
            let job = Job::new("beside", 1).spawn(&store, seven);
            job.await.map(drop)
        };
        crash.run(program).await?;
        assert_eq!(orders.all(), [1, 2, 3, 4, 5, 6, 7]);
        Ok(())
    })
    .await;
    for job in ["import", "outer", "inner", "beside"] {
        for side in ["before", "after"] {
            let crash = format!("the process died right {side} the run of `{job}` was completed");
            assert!(seen.borrow().contains(&crash), "{crash}");
        }
    }
    let crash = "the process died right before `seven` was saved as done";
    assert!(seen.borrow().iter().any(|seen| seen == crash));
}

/// Another process works on the same run, and lives on.
#[tokio::test(start_paused = true)]
async fn r39_a_process_beside_the_one_that_dies_goes_on() {
    at_every_crash(async |crash| {
        let (store, rows) = (Memory::new(), Fake::new());
        let job = async |cx: In| {
            let parts = async || Ok(vec![10, 20, 30, 40]);
            let each = async |part: Part<MemoryTx>, first: i64| {
                let new = part.read(list("rows", vec![first, first + 1])).chunks(1);
                new.write(async |tx, new| rows.write(tx, new).await).await?;
                Ok(())
            };
            cx.step("files").parts(parts).each(1, each).await?;
            Ok(())
        };
        let dies = crash.run(async || start(&store, job).await);
        let (_, other) = tokio::join!(dies, start(&store, job));
        let _ = other?;
        assert_eq!(sorted(&rows), [10, 11, 20, 21, 30, 31, 40, 41]);
        Ok(())
    })
    .await;
}

/// What a step of a random job does with its numbers.
#[derive(Debug, Clone, Copy)]
enum Does {
    Write,
    Tx,
    Run,
    SendAgain,
    SendOneAgain,
    SendOrRecord,
    /// The numbers of each part are written by a step inside of it.
    Parts,
}

/// Random jobs with one to three steps, each with its own numbers, where each function fails now and then.
#[tokio::test(start_paused = true)]
async fn r39_random_careful_jobs_pass() {
    for seed in batchwright_testkit::random::seeds(30) {
        let random = Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let pick = |end: u64| {
            let next = random
                .get()
                .wrapping_mul(0x5851_f42d_4c95_7f2d)
                .wrapping_add(1);
            random.set(next);
            (next >> 33) % end
        };
        let kinds = [
            Does::Write,
            Does::Tx,
            Does::Run,
            Does::SendAgain,
            Does::SendOneAgain,
            Does::SendOrRecord,
            Does::Parts,
        ];
        let steps: Vec<_> = (0..1 + pick(3))
            .map(|_| {
                let does = kinds[pick(7) as usize];
                (does, pick(6) as i64, 1 + pick(3) as usize, pick(3))
            })
            .collect();
        at_every_crash(async |crash| {
            let store = Memory::new();
            let done: Vec<_> = steps.iter().map(|_| (Fake::new(), Cell::new(0))).collect();
            let job = async |cx: In| {
                for ((name, step), (rows, calls)) in steps.iter().enumerate().zip(&done) {
                    let (does, numbers, size, fails) = *step;
                    // Once in so many calls, if at all.
                    let fails = || {
                        calls.set(calls.get() + 1);
                        match fails > 0 && calls.get() % (fails + 2) == 0 {
                            true => Err(passing(not_sent("it is busy"))),
                            false => Ok(()),
                        }
                    };
                    let all = || (1..=numbers).collect::<Vec<i64>>();
                    let write = async |tx: &mut MemoryTx, new: &[i64]| {
                        fails()?;
                        rows.write(tx, new).await
                    };
                    let send = async |new: &[i64], _| {
                        fails()?;
                        rows.send(new).await
                    };
                    let done = |_: Counts| ();
                    let step = cx.step(name.to_string());
                    let read =
                        |step: batchwright::Step<MemoryTx>| step.read(list("numbers", all()));
                    match does {
                        Does::Write => done(read(step).chunks(size).write(write).await?),
                        Does::Tx => step.tx(async |tx| write(tx, &all()).await).await?,
                        Does::Run => {
                            let run = async |again: bool| {
                                for number in all() {
                                    if !again || !rows.all().contains(&number) {
                                        send(&[number], again).await?;
                                    }
                                }
                                Ok(())
                            };
                            step.run(run).await?;
                        }
                        Does::SendAgain => done(read(step).chunks(size).send(Resend, send).await?),
                        Does::SendOneAgain => {
                            let one = async |new: &i64, again| send(&[*new], again).await;
                            done(read(step).at_once(size).send_one(Resend, one).await?)
                        }
                        Does::SendOrRecord => {
                            done(read(step).chunks(size).send(Record, send).await?)
                        }
                        Does::Parts => {
                            let parts = async || {
                                fails()?;
                                Ok(all())
                            };
                            let each = async |part: Part<MemoryTx>, number: i64| {
                                let new = part.step("load").read(list("numbers", vec![number]));
                                new.write(write).await?;
                                Ok(())
                            };
                            done(step.parts(parts).each(size, each).await?)
                        }
                    }
                }
                Ok(())
            };
            let report = crash.run(async || start(&store, job).await).await?;
            for ((name, step), (rows, _)) in steps.iter().enumerate().zip(&done) {
                let (does, numbers, ..) = *step;
                let (mut rows, expected) = (sorted(rows), (1..=numbers).collect::<Vec<i64>>());
                match does {
                    Does::SendAgain | Does::SendOneAgain => rows.dedup(),
                    Does::SendOrRecord => {
                        let rejects = store.rejects(report.run, 0, 100).await?.into_iter();
                        let its = rejects.filter(|reject| reject.step == name.to_string());
                        let its = its.filter_map(|reject| reject.position.as_i64());
                        rows.extend(
                            its.map(|index| index + 1)
                                .filter(|n| !rows.contains(n))
                                .collect::<Vec<_>>(),
                        );
                        rows.sort_unstable();
                    }
                    _ => {}
                }
                assert_eq!(rows, expected, "step {name} of seed {seed}: {steps:?}");
            }
            Ok(())
        })
        .await;
    }
}

// What such a test does.

/// Everything that goes wrong in a small job, in the order in which it is tried. Nobody has to remember the words, but a moment that
/// is missing here is one at which nobody looks.
#[tokio::test(start_paused = true)]
async fn r39_something_goes_wrong_at_every_moment() {
    let seen = RefCell::new(vec![]);
    let crashes = at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let (store, orders, mails) = (Memory::new(), Fake::new(), Receiver::default());
        let job = async |cx: In| {
            let new = cx.step("load").read(list("orders", vec![1, 2, 3]));
            new.chunks(2)
                .write(async |tx, rows| orders.write(tx, rows).await)
                .await?;
            let sends = cx.step("send").read(list("numbers", vec![7]));
            sends
                .send(Resend, async |rows, _| mails.gets(rows[0]).await)
                .await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    });
    let expected = [
        "nothing went wrong",
        "the process died right before the run of `import` was begun",
        "the process died right after the run of `import` was begun",
        "the process died right before `load` was begun",
        "the process died right after `load` was added to the run",
        "the process died right after `load` was begun",
        "the process died right before the 1st chunk of `load` was written",
        "the process died right before the 1st chunk of `load` was saved",
        "the process died right after the 1st chunk of `load` was saved",
        "the process died right before the 2nd chunk of `load` was written",
        "the process died right before the 2nd chunk of `load` was saved",
        "the process died right after the 2nd chunk of `load` was saved",
        "the process died right before `send` was begun",
        "the process died right after `send` was added to the run",
        "the process died right after `send` was begun",
        "the process died right before it was noted that the 1st chunk of `send` goes out",
        "the process died right after it was noted that the 1st chunk of `send` goes out",
        "the process died while the 1st chunk of `send` was going out, where it waited for the 1st time",
        "the process died while the 1st chunk of `send` was going out, where it waited for the 2nd time",
        "the process died right before it was saved that the 1st chunk of `send` went out",
        "the process died right after it was saved that the 1st chunk of `send` went out",
        "the process died right before the run of `import` was completed",
        "the process died right after the run of `import` was completed",
        "the database undid the transaction of the 1st chunk of `load`, and the same process did it once more",
        "the database undid the transaction of the 2nd chunk of `load`, and the same process did it once more",
        "the database undid the transaction of the 1st chunk of `send`, and the same process did it once more",
        "the process was asked to stop right after `load` was begun",
        "the process was asked to stop right before the 1st chunk of `load` was saved",
        "the process was asked to stop right before the 2nd chunk of `load` was saved",
        "the process was asked to stop right after `send` was begun",
        "the process was asked to stop right before it was saved that the 1st chunk of `send` went out",
    ];
    assert_eq!(crashes.await, expected.len() - 1);
    assert_eq!(*seen.borrow(), expected);
}

/// The same for parts, where a step that is split has its own words.
#[tokio::test(start_paused = true)]
async fn r39_something_goes_wrong_at_every_moment_of_parts() {
    let seen = RefCell::new(vec![]);
    at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let store = Memory::new();
        let job = async |cx: In| {
            let parts = cx.step("files").parts(async || Ok(vec![1, 2]));
            let each = async |part: Part<MemoryTx>, _: i64| match part.number() {
                0 => Ok(part.tx(async |_| Ok(())).await?),
                _ => Ok(part.step("sum").tx(async |_| Ok(())).await?),
            };
            parts.each(1, each).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    })
    .await;
    let seen = seen.into_inner();
    let died = seen
        .iter()
        .filter_map(|crash| crash.strip_prefix("the process died right "));
    let expected = [
        "before the run of `import` was begun",
        "after the run of `import` was begun",
        "before `files` was begun",
        "before `files` was split into its parts",
        "after `files` was split into its parts",
        "after part 0 of `files` was begun",
        "before part 0 of `files` was saved as done",
        "after part 0 of `files` was saved as done",
        "before another part of `files` was begun",
        "after part 1 of `files` was begun",
        "before `files[1] > sum` was begun",
        "after `files[1] > sum` was added to the run",
        "after `files[1] > sum` was begun",
        "before `files[1] > sum` was saved as done",
        "after `files[1] > sum` was saved as done",
        "before part 1 of `files` was saved as done",
        "after part 1 of `files` was saved as done",
        "before the run of `import` was completed",
        "after the run of `import` was completed",
    ];
    assert_eq!(died.collect::<Vec<_>>(), expected);
    // No function works in the transaction that ends a part with steps inside of it.
    let undone = seen
        .iter()
        .filter(|crash| crash.starts_with("the database undid"));
    assert_eq!(undone.count(), 2);
}

/// What the processes of a case have asked their store for.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<&'static str>>>);

impl Hook for Calls {
    fn call<'a, T: Send + 'a>(
        &'a self,
        name: &'static str,
        call: batchwright::store::Fut<'a, T>,
    ) -> batchwright::store::Fut<'a, T> {
        Box::pin(async move {
            self.0.lock().unwrap().push(name);
            call.await
        })
    }
}

/// Nothing comes from a dead process any more: it does not undo its transaction, it does not give its part back, and it does not say
/// how it has ended. The next one finds the part as it is when a lease has run out, but does not have to wait for that.
#[tokio::test(start_paused = true)]
async fn r39_what_dies_does_not_clean_up() {
    at_every_crash(async |crash| {
        let calls = Calls::default();
        let (store, agains) = (Memory::new(), RefCell::new(vec![]));
        let around = Around::new(store.clone(), calls.clone());
        let job = async |cx: In| {
            let work = async |again| {
                agains.borrow_mut().push(again);
                sleep(Duration::from_secs(20)).await;
                Ok(())
            };
            cx.step("work").run(work).await?;
            Ok(())
        };
        let began = Instant::now();
        let program = async || Job::new("import", 1).run(&around, job).await;
        let run = crash.run(program).await?.run;
        // The function takes 20 seconds, perhaps twice.
        assert!(
            began.elapsed() < Duration::from_secs(41),
            "{:?}",
            began.elapsed()
        );

        let (crash, calls) = (crash.to_string(), calls.0.lock().unwrap().clone());
        let starts = store.starts(run, 10).await?;
        let Some(when) = crash.strip_prefix("the process died ") else {
            return Ok(());
        };
        assert!(
            !calls.contains(&"release") && !calls.contains(&"rollback"),
            "{calls:?}"
        );
        if when.ends_with("was completed") || when.ends_with("before the run of `import` was begun")
        {
            return Ok(());
        }
        assert_eq!(starts.len(), 2);
        assert_eq!((&starts[1].ending, starts[1].is_alive), (&None, false));
        let expected: &[bool] = match when {
            "right after `work` was begun" => &[true],
            _ if when.starts_with("while") || when.contains("was saved as done") => &[false, true],
            _ => &[false],
        };
        let expected = match when {
            "right after `work` was saved as done" => &[false],
            _ => expected,
        };
        assert_eq!(*agains.borrow(), expected, "{when}");
        Ok(())
    })
    .await;
}

/// The log only has what a start says that comes after a real crash: nobody had saved anything for the part yet.
#[tokio::test(start_paused = true)]
async fn r39_a_dead_process_says_nothing() {
    let events = batchwright_testkit::events::Events::new();
    at_every_crash(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let program = async || start(&store, async |cx| Ok(load(&cx, &orders).await?)).await;
        let _ = crash.run(program).await?;
        sleep(Duration::from_secs(600)).await;
        Ok(())
    })
    .await;
    let why = "goes on with a part whose processes vanish before they save anything";
    let warnings = events.with("WARN");
    assert!(
        warnings.iter().all(|line| line.contains(why)),
        "{warnings:?}"
    );
    assert_eq!(warnings.len(), 3);
    // But the test says when it has let something happen.
    let died =
        "INFO this test wants it: the process died right after the 1st chunk of `load` was saved";
    assert_eq!(events.with(died), [died]);
}

/// A start that is asked to stop ends with an error of that kind, and a transaction that was undone is done again in the same start.
#[tokio::test(start_paused = true)]
async fn r39_a_process_that_lives_on_sees_what_goes_wrong() {
    at_every_crash(async |crash| {
        let (store, orders) = (Memory::new(), Fake::new());
        let (starts, ends) = (Cell::new(0), RefCell::new(vec![]));
        let program = async || {
            starts.set(starts.get() + 1);
            let ended = start(&store, async |cx| Ok(load(&cx, &orders).await?)).await;
            ends.borrow_mut()
                .extend(ended.as_ref().err().map(Error::kind));
            ended
        };
        let report = crash.run(program).await?;
        let crash = crash.to_string();
        let (starts, ends) = (starts.get(), ends.into_inner());
        if crash.starts_with("the process was asked to stop") {
            // If it has saved everything by then, it is done.
            assert!(
                matches!(ends[..], [] | [ErrorKind::Stopped]),
                "{crash}: {ends:?}"
            );
            assert_eq!(starts, 1 + ends.len());
            assert_eq!(ends.is_empty(), crash.contains("the 3rd chunk"), "{crash}");
        } else {
            let died = usize::from(crash.starts_with("the process died"));
            assert_eq!((starts, ends), (1 + died, vec![]), "{crash}");
            let tries = u64::from(crash.starts_with("the database undid"));
            let times = report.steps.first().map_or(0, |step| step.times.tries);
            assert_eq!(times, tries, "{crash}");
        }
        Ok(())
    })
    .await;
}

/// A program that fails now and then is started again in any case. What it does after that is tried as well.
#[tokio::test(start_paused = true)]
async fn r39_a_crash_comes_in_a_later_start_too() {
    let seen = RefCell::new(vec![]);
    at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let (store, orders, is_first) = (Memory::new(), Fake::new(), Cell::new(true));
        let program = async || {
            let is_first = is_first.replace(false);
            let job = async |cx: In| {
                if is_first {
                    return Err("the service is away".into());
                }
                Ok(load(&cx, &orders).await?)
            };
            start(&store, job).await
        };
        let _ = crash.run(program).await?;
        assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
        Ok(())
    })
    .await;
    let seen = seen.into_inner();
    for crash in [
        "the process died right before the end of the start was noted",
        "the process died right after the 2nd chunk of `load` was saved, in the 2nd start",
    ] {
        assert!(seen.iter().any(|seen| seen == crash), "{seen:#?}");
    }
}

/// So a large input does not take for ever. The first one and the last one are always among them.
#[tokio::test(start_paused = true)]
async fn r39_of_what_is_alike_some_are_tried() {
    let seen = RefCell::new(vec![]);
    let crashes = at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let store = Memory::new();
        let job = async |cx: In| {
            let new = cx
                .step("load")
                .read(list("orders", (0..100).collect::<Vec<i64>>()));
            new.chunks(1).write(async |_, _| Ok(())).await?;
            let parts = cx
                .step("files")
                .parts(async || Ok((0..20).collect::<Vec<_>>()));
            let each = async |part: Part<MemoryTx>, _: i64| {
                part.step("sum").tx(async |_| Ok(())).await?;
                Ok(())
            };
            parts.each(1, each).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    });
    assert!(crashes.await < 250);
    let seen = seen.into_inner();
    let with = |start: &str, end: &str| {
        let its = seen
            .iter()
            .filter(|crash| crash.starts_with(start) && crash.ends_with(end));
        its.cloned().collect::<Vec<_>>()
    };
    let saved = with("the process died right after", "chunk of `load` was saved");
    assert_eq!(saved.len(), 10);
    assert!(
        saved[0].contains("1st") && saved[9].contains("100th"),
        "{saved:?}"
    );
    let sums = with("the process died right after", "> sum` was saved as done");
    assert_eq!(sums.len(), 10);
    assert!(
        sums[0].contains("[0]") && sums[9].contains("[19]"),
        "{sums:?}"
    );
}

/// With the number that is in the text, and it says what the job has done, whether the test passes or not.
#[tokio::test(start_paused = true)]
async fn r39_a_crash_can_be_run_alone() {
    let seen = RefCell::new(vec![]);
    let careless = async |crash: Crash| {
        seen.borrow_mut().push((crash.number(), crash.to_string()));
        let (store, mails) = (Memory::new(), Fake::new());
        let mail = async |_| mails.send(&["a mail"]).await;
        let job = async |cx: In| Ok(cx.step("mail").run(mail).await?);
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(mails.all().len(), 1, "sent twice");
        Ok(())
    };
    let text = found(careless).await;
    let what = "the process died while the function of `mail` was at work, where it waited for the 1st time";
    let first =
        "1st start: the run of `import` was begun, `mail` was added to the run, `mail` was begun\n";
    let second = "2nd start: the run of `import` was begun, `mail` was begun, `mail` was saved as done, the run of `import` was completed\n";
    let alone = "`at_crash(6, ..)` in place of `at_every_crash(..)` runs this one alone.";
    has(
        &text,
        &[
            "sent twice",
            "This was crash 6 of 13: ",
            what,
            first,
            second,
            alone,
        ],
    );

    seen.borrow_mut().clear();
    let again = said(at_crash(6, careless)).await;
    assert_eq!(again, text.replace(&format!("\n{alone}"), ""));
    let expected = [(0, "nothing went wrong".into()), (6, what.into())];
    assert_eq!(*seen.borrow(), expected);

    // This one goes well.
    at_crash(1, careless).await;
    for number in [0, 14] {
        let text = said(at_crash(number, careless)).await;
        let what = format!("there are 13 crashes in this test, and none has the number {number}");
        assert_eq!(text, what);
    }
}

/// The job in the documentation, with the mistake that is shown there.
#[tokio::test(start_paused = true)]
async fn r39_the_documentation_shows_a_real_text() {
    const PAGE: &str = include_str!("../src/testing.rs");
    let test = async |crash: Crash, is_careful: bool| {
        let (store, orders, mails) = (Memory::new(), Fake::new(), Fake::new());
        let job = async |cx: In| {
            load(&cx, &orders).await?;
            let mail = async |again| match is_careful && again && !mails.all().is_empty() {
                true => Ok(()),
                false => mails.send(&["there are new orders"]).await,
            };
            cx.step("mail").run(mail).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        assert_eq!(mails.all().len(), 1);
        Ok(())
    };
    let careful = at_every_crash(async |crash| test(crash, true).await).await;
    assert!(
        PAGE.contains(&format!("//! These are {careful} crashes, ")),
        "{careful}"
    );

    let text = found(async |crash| test(crash, false).await).await;
    let shown = PAGE
        .split("```")
        .find_map(|block| block.strip_prefix("text\n//! "));
    let shown = shown.expect("there is no text").trim_end_matches("//! ");
    let shown = shown.replace("\n//! ", "\n").replace("\n//!", "\n");
    for (real, line) in text.lines().zip(shown.lines()) {
        // The first start has done so much that the page leaves it out.
        if line != "  1st start: .." {
            assert_eq!(real, line, "{text}");
        }
    }
    assert_eq!(text.lines().count(), shown.trim_end().lines().count());
}

/// Of a start that has done much only the beginning and the end are shown, and starts that are like each other only once.
#[tokio::test(start_paused = true)]
async fn r39_what_the_job_has_done_is_kept_short() {
    let text = found(async |crash| {
        let (store, is_first) = (Memory::new(), Cell::new(true));
        let job = async |cx: In| {
            if !is_first.replace(false) {
                return Err("it works only once".into());
            }
            let new = cx
                .step("load")
                .read(list("orders", (0..50).collect::<Vec<i64>>()));
            new.chunks(1).write(async |_, _| Ok(())).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    });
    let text = text.await;
    let why = "the program was started 10 times, and its job is not done: `import` failed: it works only once\n";
    let again =
        "2nd to 10th start: the run of `import` was begun, the end of the start was noted\n";
    has(&text, &[why, "This was crash 3 of", again]);

    let text = found(async |crash| {
        let store = Memory::new();
        let job = async |cx: In| {
            let new = cx
                .step("load")
                .read(list("orders", (0..50).collect::<Vec<i64>>()));
            new.chunks(1).write(async |_, _| Ok(())).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        match crash
            .to_string()
            .ends_with("the run of `import` was completed")
        {
            true => Err("so that it is shown".into()),
            false => Ok(()),
        }
    });
    let short = "the 5th chunk of `load` was saved, .., the 44th chunk of `load` was saved,";
    has(
        &text.await,
        &[
            "so that it is shown",
            "right before the run of `import` was completed",
            short,
        ],
    );
}

/// What else a job does, and how that is called.
#[tokio::test(start_paused = true)]
async fn r39_other_moments_have_their_words() {
    let seen = RefCell::new(vec![]);
    at_every_crash(async |crash| {
        seen.borrow_mut().push(crash.to_string());
        let (store, sent, is_busy) = (Memory::new(), Receiver::default(), Cell::new(true));
        let job = async |cx: In| {
            let prices = async |_: &mut MemoryTx| Err("there are no prices today".into());
            if let Err(error) = cx.step("prices").tx::<(), _>(prices).await {
                cx.go_on_without(error).await?;
            }
            let sends = cx.step("send").read(list("numbers", vec![1, 2, 3]));
            let send = async |rows: &[i64], _| {
                if is_busy.replace(false) {
                    return Err(passing(not_sent("it is busy")));
                }
                sent.gets(rows[0]).await
            };
            sends.chunks(3).send(Resend, send).await?;
            Ok(())
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    })
    .await;
    let seen = seen.into_inner();
    for crash in [
        "the process died right before `prices` was given back",
        "the process died right after it was noted that the job goes on without `prices`",
        "the process died right after it was saved how far `send` has come",
        "the process died right after it was noted that the 1st chunk of `send` goes out, the 2nd time",
    ] {
        assert!(seen.iter().any(|seen| seen == crash), "{crash}: {seen:#?}");
    }
}

/// So a crash can be run alone, and comes at the same moment with the same that has happened before. Nothing is left to chance, also not the
/// random part of a pause.
#[tokio::test(start_paused = true)]
async fn r39_the_same_crash_takes_the_same_way() {
    let all = async || {
        let seen = RefCell::new(vec![]);
        at_every_crash(async |crash| {
            let (store, rows, calls) = (Memory::new(), Fake::new(), Cell::new(0));
            let job = async |cx: In| {
                let parts = cx.step("files").parts(async || Ok(vec![10, 20, 30]));
                let each = async |part: Part<MemoryTx>, first: i64| {
                    let new = part.read(list("rows", vec![first, first + 1, first + 2]));
                    let new = new.chunks(2).at_once(2).map(async |row: i64| {
                        calls.set(calls.get() + 1);
                        sleep(Duration::from_millis(row as u64)).await;
                        match calls.get() % 5 {
                            0 => Err(passing("it is busy")),
                            _ => Ok(row),
                        }
                    });
                    new.write(async |tx, new| rows.write(tx, new).await).await?;
                    Ok(())
                };
                parts.each(2, each).await?;
                Ok(())
            };
            let began = Instant::now();
            let _ = crash.run(async || start(&store, job).await).await?;
            let its = (crash.to_string(), began.elapsed(), rows.all());
            seen.borrow_mut().push(its);
            Ok(())
        })
        .await;
        seen.into_inner()
    };
    let (first, second) = (all().await, all().await);
    assert!(first.len() > 40, "{}", first.len());
    for (first, second) in first.iter().zip(&second) {
        assert_eq!(first, second);
    }
}

/// As with a real one. Nothing is written any more by a job that nobody has waited for.
#[tokio::test]
async fn r39_a_process_ends_with_its_program() {
    let text = found(async |crash| {
        let (store, rows) = (Memory::new(), Fake::new());
        let program = async || {
            let (began, mut has_begun) = tokio::sync::watch::channel(false);
            let rows = rows.clone();
            let job = async move |cx: In| {
                let new = cx
                    .step("load")
                    .read(list("rows", (0..1000).collect::<Vec<i64>>()));
                let write = async |tx: &mut MemoryTx, new: &[i64]| {
                    began.send_replace(true);
                    sleep(Duration::from_millis(5)).await;
                    rows.write(tx, new).await
                };
                new.chunks(1).write(write).await?;
                Ok(())
            };
            let job = Job::new("import", 1).spawn(&store, job);
            has_begun.wait_for(|has_begun| *has_begun).await?;
            drop(job);
            Ok::<_, batchwright::BoxError>(())
        };
        crash.run(program).await?;
        let before = rows.all().len();
        sleep(Duration::from_millis(100)).await;
        assert_eq!(rows.all().len(), before);
        assert_eq!(store.find("import", "1").await?.ok_or("no run")?.at_work, 0);
        assert_eq!(before, 1000, "not all");
        Ok(())
    });
    has(&text.await, &["not all", "This was without any crash."]);
}

// What is no test of a job.

#[tokio::test(start_paused = true)]
async fn r39_a_test_that_fails_without_a_crash_says_so() {
    // The text of the test itself comes first, whether it has panicked or returned an error.
    let text = found(async |crash| {
        let _ = crash
            .run(async || start(&Memory::new(), async |_| Ok(())).await)
            .await?;
        assert_eq!(1 + 1, 3, "wrong");
        Ok(())
    });
    let text = text.await;
    assert!(
        text.starts_with("assertion `left == right` failed: wrong"),
        "{text}"
    );
    assert!(text.ends_with("This was without any crash."), "{text}");
    let text = found(async |crash| {
        let _ = crash
            .run(async || start(&Memory::new(), async |_| Ok(())).await)
            .await?;
        Err("there is no such table".into())
    });
    assert_eq!(
        text.await,
        "there is no such table\n\nThis was without any crash."
    );
}

#[tokio::test(start_paused = true)]
async fn r39_a_test_without_a_job_fails() {
    let text = found(async |_| Ok(())).await;
    has(&text, &["the test has not started a program"]);
    let text = found(async |crash| crash.run(async || Ok::<_, Error>(())).await).await;
    has(
        &text,
        &[
            "the program has not started a job that can be seen here",
            "`tokio::spawn`",
        ],
    );
    // One that is started in a task of its own would live on.
    let text = found(async |crash| {
        let program = async || {
            let job = Job::new("import", 1);
            let empty = async |_: In| Ok(());
            tokio::spawn(async move { job.run(&Memory::new(), empty).await.map(drop) }).await
        };
        crash.run(program).await?.map_err(Into::into)
    });
    has(
        &text.await,
        &["the program has not started a job that can be seen here"],
    );
}

/// The second time nothing is left to do, so no crash would come.
#[tokio::test(start_paused = true)]
async fn r39_a_test_whose_run_is_completed_already_fails() {
    let (store, orders) = (Memory::new(), Fake::new());
    let text = found(async |crash| {
        let program = async || start(&store, async |cx| Ok(load(&cx, &orders).await?)).await;
        let _ = crash.run(program).await?;
        Ok(())
    });
    has(
        &text.await,
        &[
            "the run was completed before, so the job had nothing to do",
            "`crash.number()`",
        ],
    );

    // With another key each time the same store is as good as a new one.
    let orders = Fake::new();
    let crashes = at_every_crash(async |crash| {
        let before = orders.all().len();
        let job = Job::new("import", format!("crash {}", crash.number()));
        let job = RefCell::new(Some(job));
        let program = async || {
            let key = format!("crash {}", crash.number());
            let job = job.take().unwrap_or_else(|| Job::new("import", key));
            job.run(&store, async |cx| Ok(load(&cx, &orders).await?))
                .await
        };
        let _ = crash.run(program).await?;
        assert_eq!(orders.all().len(), before + 5);
        Ok(())
    });
    assert_eq!(crashes.await, 23);
}

/// On a paused clock this takes ten seconds, because nobody can tell it from a program that computes.
#[tokio::test(start_paused = true)]
async fn r39_a_program_that_hangs_fails_the_test() {
    let text = found(async |crash| {
        let (store, is_first) = (Memory::new(), Cell::new(true));
        let job = async |cx: In| {
            load(&cx, &Fake::new()).await?;
            // It waits for a word of the process that has died.
            match is_first.replace(false) {
                true => Ok(()),
                false => std::future::pending().await,
            }
        };
        let _ = crash.run(async || start(&store, job).await).await?;
        Ok(())
    });
    let when = "the process died right before the run of `import` was completed.";
    has(
        &text.await,
        &["the program has not come to its end within 10s", when],
    );
}

/// A database that is asked on a paused clock is no good, and nobody would think of that.
#[tokio::test(start_paused = true)]
async fn r39_a_database_on_a_paused_clock_is_named() {
    let hint = "The clock of this test is paused (`start_paused`). A database does not go together with that";
    // Some other store than the one in the memory.
    let sim = batchwright_testkit::sim::Sim::new(1);
    let text = found(async |crash| {
        let job = async |_| Err::<(), _>("the database did not answer within 30s".into());
        let program = async || Job::new("import", 1).run(&sim.process("a"), job).await;
        crash.run(program).await.map(drop)
    });
    has(
        &text.await,
        &[
            "the database did not answer",
            "This was without any crash. ",
            hint,
        ],
    );
    // It can also be the test itself that asks, before there is a job.
    has(
        &found(async |_| Err("pool timed out".into())).await,
        &["pool timed out", hint],
    );
    let text = found(async |crash| {
        let job = async |_: In| Err::<(), _>("something else".into());
        let program = async || Job::new("import", 1).run(&Memory::new(), job).await;
        crash.run(program).await.map(drop)
    });
    assert!(!text.await.contains(hint));
}

/// A test has a store around the one of the job. If that has a new call that does something else when nobody has written it, the job would be
/// tested with another store than it has. The compiler only says so of calls without a body.
#[test]
fn r39_every_call_reaches_the_store_of_the_job() {
    const STORE: &str = include_str!("../src/store.rs");
    const AROUND: &str = include_str!("../src/testing/watched.rs");
    let (_, calls) = STORE.split_once("pub trait Store").expect("no trait");
    let (calls, _) = calls.split_once("\n}\n").expect("no end");
    let calls = calls
        .lines()
        .filter_map(|line| line.trim().strip_prefix("fn "));
    let names = calls.map(|line| line.split(['<', '(']).next().unwrap_or(line));
    let names: Vec<_> = names.collect();
    assert!(names.contains(&"commit") && names.len() > 30, "{names:?}");
    for name in names {
        let calls = format!("self.store.{name}(");
        assert!(AROUND.contains(&calls), "`{name}` does not reach it");
    }
}

/// The same with the store of the test kit, which takes its time for each call and locks the rows of an open transaction.
#[tokio::test(start_paused = true)]
async fn r39_any_store_can_be_used() {
    let crashes = at_every_crash(async |crash| {
        let sim = batchwright_testkit::sim::Sim::new(7);
        let job = async |cx: Cx<batchwright_testkit::sim::SimTx>| {
            let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
            let write = async |tx: &mut batchwright_testkit::sim::SimTx, rows: &[i64]| {
                for row in rows {
                    tx.insert("orders", *row, "new").await?;
                }
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let program = async || Job::new("import", 1).run(&sim, job).await;
        let _ = crash.run(program).await?;
        assert_eq!(sim.keys("orders"), [1, 2, 3, 4, 5]);
        Ok(())
    });
    assert_eq!(crashes.await, 23);
}

// Only some chunks.

#[tokio::test(start_paused = true)]
async fn r39_ends_after_so_many_chunks() -> Result<()> {
    for (wanted, rows) in [(1, 2), (2, 4), (3, 5), (9, 5)] {
        let (store, orders) = (Memory::new(), Fake::new());
        let done = Cell::new(false);
        let work = async |cx: In| {
            load(&cx, &orders).await?;
            done.set(true);
            cx.step("after")
                .tx(async |tx| orders.write(tx, &[6]).await)
                .await?;
            Ok(())
        };
        let run = chunks(&store, wanted, work).await?;
        let is_whole = wanted > 3;
        let expected: Vec<i64> = (1..=rows + i64::from(is_whole)).collect();
        assert_eq!(orders.all(), expected, "{wanted}");
        assert_eq!(
            (run.counts.read, run.counts.written),
            (rows as u64, rows as u64)
        );
        let state = if is_whole { "completed" } else { "abandoned" };
        assert_eq!((run.state.as_str(), done.get()), (state, is_whole));
        // Nobody works on it any more, and what is left can be looked at.
        assert_eq!((run.at_work, run.starts), (0, 1));
        let steps = store.steps(run.run).await?;
        assert_eq!((steps[0].step.as_str(), steps[0].owned), ("load", 0));
    }
    Ok(())
}

/// Each time it is another run, so the same store can be used for several.
#[tokio::test(start_paused = true)]
async fn r39_one_chunk_shows_what_becomes_of_its_items() -> Result<()> {
    let (store, orders, sent) = (Memory::new(), Fake::new(), Fake::new());
    let bad = async |cx: In| {
        let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
        let new = new.chunks(3).max_rejects(1).map(async |n: i64| match n {
            2 => Err("2 is a bad one".into()),
            n => Ok(n),
        });
        new.write(async |tx, rows| orders.write(tx, rows).await)
            .await?;
        Ok(())
    };
    let run = chunks(&store, 1, bad).await?;
    let counts = run.counts;
    assert_eq!((counts.read, counts.written, counts.rejected), (3, 2, 1));
    let rejects = store.rejects(run.run, 0, 10).await?;
    assert_eq!(rejects.len(), 1);
    assert_eq!(rejects[0].reason, "2 is a bad one");
    assert_eq!(orders.all(), [1, 3]);

    // The same for items that go out.
    let sends = async |cx: In| {
        let sends = cx.step("send").read(list("orders", vec![1, 2, 3, 4, 5]));
        sends
            .chunks(2)
            .send(Record, async |rows, _| sent.send(rows).await)
            .await?;
        Ok(())
    };
    let other = chunks(&store, 2, sends).await?;
    assert_ne!(other.run, run.run);
    assert_eq!((other.counts.written, other.counts.in_doubt), (4, 0));
    assert_eq!(sent.all(), [1, 2, 3, 4]);
    Ok(())
}

/// Also if several parts are worked on at the same time. What the others were doing is undone.
#[tokio::test(start_paused = true)]
async fn r39_counts_the_chunks_of_all_parts() -> Result<()> {
    for wanted in 1..=8 {
        let (store, rows) = (Memory::new(), Fake::new());
        let work = async |cx: In| {
            let parts = cx.step("files").parts(async || Ok(vec![10, 20, 30, 40]));
            let each = async |part: Part<MemoryTx>, first: i64| {
                let new = part.read(list("rows", vec![first, first + 1])).chunks(1);
                new.write(async |tx, new| rows.write(tx, new).await).await?;
                Ok(())
            };
            parts.each(3, each).await?;
            Ok(())
        };
        let run = chunks(&store, wanted, work).await?;
        assert_eq!(rows.all().len() as u64, wanted);
        assert_eq!(run.counts.written, wanted);
        assert_eq!(store.steps(run.run).await?[0].owned, 0);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn r39_chunks_says_what_goes_wrong() {
    let store = Memory::new();
    let none = chunks(&store, 0, async |_| Ok(())).await.unwrap_err();
    assert_eq!(none.kind(), ErrorKind::Misuse);
    assert!(store.runs(&RunQuery::new()).await.unwrap().is_empty());
    let fails = async |cx: In| {
        let new = cx.step("load").read(list("orders", vec![1, 2]));
        new.write(async |_, _| Err("there is no such table".into()))
            .await?;
        Ok(())
    };
    let error = chunks(&store, 1, fails).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Function);
    // Nobody finds an open run there with which nobody goes on.
    let open = store.runs(&RunQuery::new().open()).await.unwrap();
    assert!(open.is_empty(), "{open:?}");
    assert!(
        format!("{error:?}").contains("there is no such table"),
        "{error:?}"
    );
}
