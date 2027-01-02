//! Files that a job writes (R34).

use batchwright::memory::Memory;
use batchwright::store::{Cause, Store};
use batchwright::{
    Counts, Doubt, Error, ErrorKind, Job, OutFile, Report, Result, Source, csv, csv_line,
    fixed_width, json_array, json_line, json_lines, lines, list,
};
use batchwright_testkit::disk::{Disk, Names};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::io::{self, Read, Write};
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::sleep;

/// What [`export`] writes, whatever happens.
fn whole() -> String {
    let rows = (1..=13).filter(|n| n % 5 != 0).map(|n| format!("{n}\n"));
    format!("numbers\n{}11 of 13\n", rows.collect::<String>())
}

/// Writes thirteen numbers, of which two are bad, and three with each save.
async fn export(p: Process, file: OutFile) -> Result<Report<Counts>, Error> {
    p.job(Job::new("job", 1), async |cx| {
        let file = file.clone().header("numbers\n");
        let file = file.footer(|counts| format!("{} of {}\n", counts.written, counts.read));
        let numbers = cx.step("export").read(p.numbers(1..=13)).chunks(3);
        let lines = numbers.max_rejects(2).map(async |n| match n % 5 {
            0 => Err("not this one".into()),
            _ => Ok(format!("{n}\n")),
        });
        Ok(lines.write_to(file).await?)
    })
    .await
}

/// Runs [`export`] on this disk.
async fn export_to(disk: &Disk, p: Process) -> Result<Report<Counts>, Error> {
    let file = disk.file(&p, "numbers.txt");
    export(p, file).await
}

/// Whether a file can be left that nobody needs, because the database has lost who has written it.
fn can_be_left(case: &Case) -> bool {
    let mut faults = case.faults.iter().map(|planned| &planned.fault);
    faults.any(|fault| matches!(fault, Fault::Failover(_)))
}

// ----- a fault at every point -----

fn explore(processes: usize, pairs: usize) {
    let disk = Disk::new();
    let program = async |p: Process| export_to(&disk, p).await;
    let check = |sim: &Sim, case: &Case| {
        assert_eq!(disk.text("numbers.txt"), Some(whole()));
        assert_eq!(disk.seen("numbers.txt"), [whole()]);
        let counts = sim.parts()[0].counts;
        assert_eq!((counts.read, counts.written, counts.rejected), (13, 11, 2));
        if !can_be_left(case) {
            assert_eq!(disk.names(), ["numbers.txt"]);
        }
    };
    let clean = disk.clone();
    let explorer = Explorer::new(program, check).setup(move |_| clean.clear());
    explorer.processes(processes).pairs(pairs).run();
}

#[test]
fn r34_every_item_is_in_the_file_once_whatever_happens() {
    explore(1, 500);
}

/// One of them wakes up in the middle of whatever the other one does.
#[test]
fn r34_every_item_is_in_the_file_once_with_two_processes() {
    explore(2, 300);
}

/// The computer loses its power at every point, and keeps nothing for which the engine has not waited. The database is on another one.
#[test]
fn r34_everything_that_is_saved_is_on_the_disk() {
    for names in [Names::Lost, Names::Kept] {
        let disk = Disk::new();
        let program = async |p: Process| disk.on(names, export_to(&disk, p)).await;
        let check = |_: &Sim, _: &Case| {
            assert_eq!(disk.text("numbers.txt"), Some(whole()));
            assert_eq!(disk.seen("numbers.txt"), [whole()]);
        };
        let clean = disk.clone();
        let explorer = Explorer::new(program, check).setup(move |_| clean.clear());
        let deaths = [Fault::DieBefore, Fault::DieAfter];
        explorer.faults(deaths).pairs(500).run();
    }
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut packed = GzEncoder::new(vec![], Compression::fast());
    packed.write_all(bytes)?;
    Ok(packed.finish()?)
}

/// Writes two packed files at the same time, and puts them together in the next step.
async fn packed_parts(disk: &Disk, p: Process) -> Result<Report<()>, Error> {
    p.job(Job::new("job", 1), async |cx| {
        let parts = cx.step("export").parts(async || Ok(vec![10, 20]));
        let each = parts.each(2, async |part, first: i64| {
            let file = disk.file(&p, &format!("{}.gz", part.number()));
            let numbers = part.read(p.numbers(first..first + 5)).chunks(2);
            let lines = numbers.map(async |n| Ok(format!("{n}\n")));
            lines.write_to(file.pack(gzip)).await?;
            Ok(())
        });
        each.await?;
        let all = async |_again| {
            p.point("put together").await?;
            let parts = ["0.gz", "1.gz"].map(|name| disk.bytes(name).unwrap());
            disk.put("all.gz", parts.concat());
            Ok(())
        };
        Ok(cx.step("put together").run(all).await?)
    })
    .await
}

#[test]
fn r34_every_part_writes_a_packed_file_whatever_happens() {
    let disk = Disk::new();
    let program = async |p: Process| packed_parts(&disk, p).await;
    let check = |sim: &Sim, case: &Case| {
        let unpacked = |name: &str| {
            let (packed, mut text) = (disk.bytes(name).unwrap(), String::new());
            let size = MultiGzDecoder::new(&packed[..]).read_to_string(&mut text);
            size.expect("it is a packed file");
            text
        };
        assert_eq!(unpacked("0.gz"), "10\n11\n12\n13\n14\n");
        assert_eq!(unpacked("1.gz"), "20\n21\n22\n23\n24\n");
        assert_eq!(unpacked("all.gz"), unpacked("0.gz") + &unpacked("1.gz"));
        assert_eq!(disk.seen("0.gz").len(), 1);
        let parts = sim.parts();
        assert!(parts.iter().all(|part| part.sending.is_none()));
        if !can_be_left(case) {
            assert_eq!(disk.names(), ["0.gz", "1.gz", "all.gz"]);
        }
    };
    let clean = disk.clone();
    let explorer = Explorer::new(program, check).setup(move |_| clean.clear());
    explorer.processes(2).pairs(300).run();
}

// ----- what is there when a start goes on -----

/// Writes these numbers, three with each save, and counts how many of them come to a function of the job.
async fn numbers(
    p: &Process,
    file: OutFile,
    all: std::ops::RangeInclusive<i64>,
    called: &AtomicUsize,
) -> Result<Report<Counts>, Error> {
    p.job(Job::new("job", 1), async |cx| {
        let numbers = cx.step("export").read(p.numbers(all.clone())).chunks(3);
        let lines = numbers.map(async |n| {
            called.fetch_add(1, Relaxed);
            Ok(format!("{n}\n"))
        });
        Ok(lines.write_to(file.clone()).await?)
    })
    .await
}

/// The lines with these numbers.
fn lines_of(all: impl IntoIterator<Item = i64>) -> String {
    all.into_iter().map(|n| format!("{n}\n")).collect()
}

/// A process that dies once the numbers up to 6 are saved.
async fn half(sim: &Sim, disk: &Disk, name: &str, called: &AtomicUsize) {
    let process = sim.process("a").on("commit", 2, Fault::DieAfter);
    let program = async |p: Process| numbers(&p, disk.file(&p, name), 1..=10, called).await;
    assert!(process.start(program).await.died());
    assert_eq!(sim.parts()[0].position, Some(6.into()));
}

/// In a container the disk can go away with the process. What is missing is noticed before a function of the job is called, and every start
/// says so, until the file is back.
#[tokio::test(start_paused = true)]
async fn r34_a_half_written_file_that_is_gone_ends_every_start() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    half(&sim, &disk, "numbers.txt", &called).await;
    let name = disk.names().remove(0);
    let bytes = disk.bytes(&name).unwrap();
    let before = called.load(Relaxed);
    let program =
        async |p: Process| numbers(&p, disk.file(&p, "numbers.txt"), 1..=10, &called).await;

    // Nothing is there, or less than was saved, or something else that is as long.
    let other = [&b"9"[..], &bytes[1..]].concat();
    for left in [None, Some(&bytes[..11]), Some(&other)] {
        disk.clear();
        if let Some(left) = left {
            disk.put(&name, left);
        }
        for start in ["b", "c"] {
            let error = sim.process(start).start(program).await.error();
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            let (error, path) = (format!("{error:?}"), disk.folder().join(&name));
            let what = format!("there is no {} with the 12 bytes", path.display());
            assert!(error.contains(&what), "{error}");
            let left = left.map(|_| name.clone());
            assert_eq!(disk.names(), left.into_iter().collect::<Vec<_>>());
        }
    }
    // Only the last one looks like the right one until it is read.
    assert_eq!(called.load(Relaxed), before + 6);
    assert_eq!(sim.parts()[0].position, Some(6.into()));

    // What comes behind that was never saved.
    disk.put(&name, [&bytes[..], b"77\n78"].concat());
    sim.process("d").start(program).await.completed();
    assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)));
    assert_eq!(disk.names(), ["numbers.txt"]);
}

/// The same once everything is written, and only the name is missing.
#[tokio::test(start_paused = true)]
async fn r34_a_whole_file_that_is_another_one_now_gets_no_name() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let program =
        async |p: Process| numbers(&p, disk.file(&p, "numbers.txt"), 1..=10, &called).await;
    let first = sim.process("a");
    let first = first.on("give the file its name", 1, Fault::DieBefore);
    assert!(first.start(program).await.died());
    let name = disk.names().remove(0);
    let bytes = disk.bytes(&name).unwrap();
    for other in [
        &bytes[..20],
        &[&bytes[..20], b"!"].concat(),
        &[&bytes[..], b"!"].concat(),
    ] {
        disk.put(&name, other);
        for start in ["b", "c"] {
            let error = sim.process(start).start(program).await.error();
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            assert_eq!(disk.names(), [&*name]);
        }
    }
    disk.put(&name, bytes);
    sim.process("d").start(program).await.completed();
    assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)));
    assert_eq!(called.load(Relaxed), 10, "there was nothing to read");
}

/// Three parts, each with a file of its own, on the disk of this process.
async fn three(p: &Process, disk: &Disk) -> Result<Report<Counts>, Error> {
    p.job(Job::new("job", 1), async |cx| {
        let parts = cx.step("export").parts(async || Ok(vec![10, 20, 30]));
        let each = parts.each(3, async |part, first: i64| {
            let file = disk.file(p, &format!("{}.txt", part.number()));
            let numbers = part.read(p.numbers(first..first + 5)).chunks(2);
            let lines = numbers.map(async |n| Ok(format!("{n}\n")));
            lines.write_to(file).await?;
            Ok(())
        });
        Ok(each.await?)
    })
    .await
}

/// Each computer has a disk of its own. What the first one has begun can only be done there, and the second one does the rest.
#[tokio::test(start_paused = true)]
async fn r34_a_computer_without_the_file_does_the_other_parts() {
    let (sim, first, second) = (Sim::new(1), Disk::new(), Disk::new());
    let on_first = async |p: Process| three(&p, &first).await;
    let on_second = async |p: Process| three(&p, &second).await;
    let died = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(died.start(on_first).await.died());
    let begun = sim.parts().iter().position(|part| part.seq > 0).unwrap();

    for (start, seconds) in [("b", 0), ("c", 1)] {
        let error = sim.process(start).start(on_second).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        let error = format!("{error:?}");
        assert!(error.contains(&format!("part {begun}")), "{error}");
        assert_eq!(error.matches("is gone").count(), 1, "{error}");
        let done = sim.parts().iter().filter(|part| part.done).count();
        assert_eq!((done, second.names().len()), (2, 2));
        sleep(Duration::from_secs(seconds)).await;
    }
    let report = sim.process("d").start(on_first).await.ok();
    assert_eq!(report.value.written, 15);
    let name = format!("{begun}.txt");
    let from = 10 * (begun as i64 + 1);
    assert_eq!(first.text(&name), Some(lines_of(from..from + 5)));
}

/// Whoever had a file of this name before keeps it until the new one is whole. The engine does not take it for the one it has lost, also if
/// it is as long.
#[tokio::test(start_paused = true)]
async fn r34_an_old_file_stays_until_the_new_one_is_whole() {
    let old = lines_of([9, 8, 7, 6, 5, 4, 3, 2, 1, 10]);
    for point in ["commit", "give the file its name"] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        disk.put("numbers.txt", &old);
        let program =
            async |p: Process| numbers(&p, disk.file(&p, "numbers.txt"), 1..=10, &called).await;
        let died = sim.process("a").on(point, 1, Fault::DieAfter);
        let died = match point {
            "commit" => died,
            _ => sim.process("a").on(point, 1, Fault::DieBefore),
        };
        assert!(died.start(program).await.died());
        assert_eq!(disk.text("numbers.txt"), Some(old.clone()));
        assert_eq!(disk.names().len(), 2);

        // The half of it is gone, and the old one has the same length.
        let name = disk.names().remove(0);
        let bytes = disk.bytes(&name).unwrap();
        std::fs::remove_file(disk.folder().join(&name)).unwrap();
        let before = called.load(Relaxed);
        let error = sim.process("b").start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        assert_eq!(called.load(Relaxed), before);
        assert_eq!(disk.text("numbers.txt"), Some(old.clone()));

        disk.put(&name, bytes);
        sim.process("c").start(program).await.completed();
        assert_eq!(disk.seen("numbers.txt"), [old.clone(), lines_of(1..=10)]);
        assert_eq!(disk.names(), ["numbers.txt"]);
    }
}

// ----- a disk that does not do what it should -----

/// A file in this folder, for which this happens before the thing with this name is done for the n-th time.
fn troubled(
    path: impl AsRef<Path>,
    what: &'static str,
    nth: usize,
    trouble: impl Fn(&Path) -> io::Result<()> + Send + Sync + 'static,
) -> OutFile {
    let (times, trouble) = (Arc::new(AtomicUsize::new(0)), Arc::new(trouble));
    OutFile::new(path).asks(move |now, path| {
        let is_it = now == what && times.fetch_add(1, Relaxed) + 1 == nth;
        let done = if is_it { trouble(path) } else { Ok(()) };
        Box::pin(async move { Ok(done?) })
    })
}

fn is_full() -> io::Error {
    io::Error::from_raw_os_error(28)
}

/// What was saved stays, and the next start goes on as soon as there is room. A file of which nothing was saved takes no room away.
#[tokio::test(start_paused = true)]
async fn r34_a_full_disk_ends_the_step_and_the_next_start_goes_on() {
    for (what, nth, saved) in [
        ("create", 1, 0),
        ("write", 1, 0),
        ("write", 3, 6),
        ("wait until the disk has", 2, 3),
        ("give the file its name", 1, 10),
    ] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let path = disk.folder().join("numbers.txt");
        let full = troubled(&path, what, nth, |_| Err(is_full()));
        let process = sim.process("a");
        let error = numbers(&process, full, 1..=10, &called).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        let error = format!("{error:?}");
        for part in [
            "step `export`: cannot write its file",
            &format!("cannot {what} {}", disk.folder().display()),
            "No space left on device",
        ] {
            assert!(error.contains(part), "{error}");
        }
        let left = disk.names();
        assert_eq!(left.len(), usize::from(saved > 0), "{what} {nth}: {left:?}");
        assert_eq!(sim.parts()[0].counts.written, saved, "{what} {nth}");

        // There is not even room for a copy.
        if (1..10).contains(&saved) {
            let full = troubled(&path, "copy what was saved to", 1, |_| Err(is_full()));
            let error = numbers(&sim.process("b"), full, 1..=10, &called).await;
            assert!(error.is_err());
            assert_eq!(disk.names(), left);
        }
        let process = sim.process("c");
        let file = disk.file(&process, "numbers.txt");
        let report = numbers(&process, file, 1..=10, &called).await.unwrap();
        assert_eq!(report.value.written, 10);
        assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)));
        assert_eq!(disk.names(), ["numbers.txt"]);
    }
}

/// One of three files cannot be written. The others are, and the next start only has to do that one.
#[tokio::test(start_paused = true)]
async fn r34_a_file_that_cannot_be_written_does_not_stop_the_others() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: &Process, is_full_now: bool| {
        p.job(Job::new("job", 1), async |cx| {
            let parts = cx.step("export").parts(async || Ok(vec![10, 20, 30]));
            let each = parts.each(3, async |part, first: i64| {
                let path = disk.folder().join(format!("{}.txt", part.number()));
                let nth = if is_full_now && first == 20 { 2 } else { 0 };
                let file = troubled(path, "write", nth, |_| Err(is_full()));
                let numbers = part.read(p.numbers(first..first + 5)).chunks(2);
                let lines = numbers.map(async |n| Ok(format!("{n}\n")));
                lines.write_to(file).await?;
                Ok(())
            });
            Ok(each.await?)
        })
        .await
    };
    let (a, b) = (sim.process("a"), sim.process("b"));
    let (first, second) = tokio::join!(program(&a, true), program(&b, true));
    let errors: Vec<_> = [first, second]
        .into_iter()
        .filter_map(Result::err)
        .collect();
    assert!(!errors.is_empty());
    for error in errors {
        let error = format!("{error:?}");
        assert!(
            error.contains("step `export`, part 1: cannot write"),
            "{error}"
        );
    }
    let parts = sim.parts();
    let done: Vec<_> = parts.iter().map(|part| part.done).collect();
    assert_eq!(done, [true, false, true]);
    assert_eq!(disk.text("1.txt"), None);
    let report = program(&sim.process("c"), false).await.unwrap();
    assert_eq!(report.value.written, 15);
    for (name, first) in [("0.txt", 10), ("1.txt", 20), ("2.txt", 30)] {
        assert_eq!(disk.text(name), Some(lines_of(first..first + 5)));
    }
    assert_eq!(disk.names().len(), 3);
}

/// The disk says yes, and has fewer bytes than it was given. Nothing of this is saved, and the next start writes it once more.
#[tokio::test(start_paused = true)]
async fn r34_a_disk_that_loses_bytes_is_noticed() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let path = disk.folder().join("numbers.txt");
    let loses = troubled(&path, "look at", 2, |path| {
        let file = std::fs::File::options().write(true).open(path)?;
        file.set_len(file.metadata()?.len() - 1)
    });
    let error = numbers(&sim.process("a"), loses, 1..=10, &called).await;
    let error = format!("{:?}", error.unwrap_err());
    assert!(
        error.contains("has 11 bytes after everything was written, and it should have 12"),
        "{error}"
    );
    assert_eq!(sim.parts()[0].position, Some(3.into()));
    let process = sim.process("b");
    let file = disk.file(&process, "numbers.txt");
    let report = numbers(&process, file, 1..=10, &called).await.unwrap();
    assert_eq!(report.value.written, 10);
    assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)));
}

/// Somebody tidies up in the folder while the step is at work. What was written is still there as long as the file is open.
#[tokio::test(start_paused = true)]
async fn r34_a_file_that_somebody_has_deleted_is_written_anew() {
    for nth in [1, 2, 4] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let path = disk.folder().join("numbers.txt");
        let deleted = troubled(&path, "look at", nth, |path| std::fs::remove_file(path));
        let report = numbers(&sim.process("a"), deleted, 1..=10, &called).await;
        assert_eq!(report.unwrap().value.written, 10);
        assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)), "{nth}");
        assert_eq!(disk.names(), ["numbers.txt"]);
    }
}

/// An error that passes is tried again, such as one of a disk in the network. So is one of the function that packs.
#[tokio::test(start_paused = true)]
async fn r19_a_disk_that_is_away_for_a_moment_is_asked_again() {
    for what in [
        "make",
        "create",
        "write",
        "wait until the disk has",
        "wait until the disk has the names in",
        "look at",
        "give the file its name",
        "pack",
    ] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let path = disk.folder().join("numbers.txt");
        let away = || Err(io::ErrorKind::TimedOut.into());
        let file = troubled(&path, what, 1, move |_| away());
        let packs = AtomicU32::new(0);
        let file = file.pack(move |bytes| match what {
            "pack" if packs.fetch_add(1, Relaxed) == 1 => Ok(away().map(|()| vec![])?),
            _ => Ok(bytes.into()),
        });
        let process = sim.process("a");
        let report = numbers(&process, file, 1..=10, &called).await.unwrap();
        assert_eq!(report.value.written, 10);
        assert_eq!(report.steps[0].times.tries, 1, "{what}");
        assert_eq!(called.load(Relaxed), 10, "{what}");
        assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)), "{what}");
        assert_eq!(disk.names(), ["numbers.txt"]);
    }
}

/// The file of an owner is there already when it tries again to begin. That is none that somebody else has left, so it does not go away with
/// the first save.
#[tokio::test(start_paused = true)]
async fn r19_the_file_from_the_first_try_is_not_deleted() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    half(&sim, &disk, "a.txt", &called).await;
    let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
    let died = sim
        .process("b")
        .on("look at", 1, Fault::FailBefore(Cause::Passing));
    let died = died.on("write", 2, Fault::DieBefore);
    assert!(died.start(program).await.died());
    sim.process("c").start(program).await.completed();
    assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10)));
}

/// The disk does not want to delete a file right now, or does not answer at all. Nobody waits for that for long, and the next save tries it
/// again.
#[tokio::test(start_paused = true)]
async fn r15_nobody_waits_for_a_file_that_cannot_be_deleted() {
    for fault in [
        Fault::FailBefore(Cause::Other),
        Fault::FailBefore(Cause::Passing),
        Fault::HangBefore,
    ] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
        let died = sim.process("a").on("commit", 1, Fault::DieAfter);
        assert!(died.start(program).await.died());
        let (before, process) = (sim.elapsed(), sim.process("b"));
        process
            .clone()
            .on("delete", 1, fault.clone())
            .start(program)
            .await
            .completed();
        let deletes = process
            .points()
            .into_iter()
            .filter(|point| point.name == "delete");
        assert_eq!(deletes.count(), 2, "{fault:?}");
        assert_eq!(disk.names(), ["a.txt"], "{fault:?}");
        // One lease for the process that has died, and one for the disk.
        assert!(
            sim.elapsed() - before < Duration::from_secs(65),
            "{fault:?}"
        );

        // The same for one that leaves nothing, because nothing was saved.
        let (sim, disk) = (Sim::new(1), Disk::new());
        let process = sim
            .process("a")
            .on("write", 1, Fault::FailBefore(Cause::Other));
        let process = process.on("delete", 1, fault.clone());
        let error = process
            .start(async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await);
        assert_eq!(error.await.error().kind(), ErrorKind::Function);
        assert!(sim.elapsed() < Duration::from_secs(35), "{fault:?}");
    }
}

/// Whatever can be known before is said before anything is read, and not when everything is written.
#[tokio::test(start_paused = true)]
async fn r34_a_place_where_no_file_can_be_is_refused_at_once() {
    use std::os::unix::fs::PermissionsExt;
    let disk = Disk::new();
    let (folder, closed) = (disk.folder().join("folder"), disk.folder().join("closed"));
    std::fs::create_dir(&folder).unwrap();
    std::fs::create_dir(&closed).unwrap();
    std::fs::set_permissions(&closed, PermissionsExt::from_mode(0o555)).unwrap();
    let mut cases = vec![
        (folder.clone(), "it is there already, and it is no file"),
        (folder.join("none/a.txt"), "there is no folder for it"),
        ("/dev/null".into(), "it is no file"),
        (folder.join("x".repeat(256)), "name too long"),
    ];
    // Nobody keeps the administrator out.
    if std::fs::write(closed.join("a"), "").is_err() {
        cases.push((closed.join("a.txt"), "Permission denied"));
    }
    for (path, what) in cases {
        let (sim, called) = (Sim::new(1), AtomicUsize::new(0));
        for start in ["a", "b"] {
            let process = sim.process(start);
            let error = numbers(&process, OutFile::new(&path), 1..=10, &called).await;
            let error = error.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
            let error = format!("{error:?}").to_lowercase();
            assert!(error.contains(&what.to_lowercase()), "{what}: {error}");
            let is_read = process.points().iter().any(|point| point.name == "page");
            assert!(!is_read, "{what}");
        }
        assert_eq!(sim.parts()[0].seq, 0);
    }
    assert!(std::fs::read_dir(&folder).unwrap().next().is_none());

    // The program can only be wrong here.
    for path in ["", "/", "out/.."] {
        let (sim, called) = (Sim::new(1), AtomicUsize::new(0));
        for start in ["a", "b"] {
            let file = OutFile::new(path);
            let error = numbers(&sim.process(start), file, 1..=10, &called).await;
            let error = error.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
            assert!(format!("{error:?}").contains("needs the name of a file"));
        }
    }
}

/// Linux takes any bytes as a name, and macOS only UTF-8. If the name cannot be had, nobody hears of it only after hours.
#[tokio::test(start_paused = true)]
async fn r34_a_name_need_not_be_a_text() {
    use std::os::unix::ffi::OsStrExt;
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let name = std::ffi::OsStr::from_bytes(b"caf\xe9 au lait.txt");
    let path = disk.folder().join(name);
    let is_possible = std::fs::write(&path, "old").is_ok();
    let process = sim.process("a");
    let ended = numbers(&process, OutFile::new(&path), 1..=10, &called).await;
    if is_possible {
        assert_eq!(ended.unwrap().value.written, 10);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), lines_of(1..=10));
        assert_eq!(disk.names().len(), 1);
    } else {
        ended.unwrap_err();
        assert_eq!((sim.parts()[0].seq, called.load(Relaxed)), (0, 0));
        assert_eq!(disk.names(), [""; 0]);
    }
    let path = disk.folder().join("주문 내역 \"1\".txt");
    let sim = Sim::new(1);
    let ended = numbers(&sim.process("a"), OutFile::new(&path), 1..=10, &called).await;
    assert_eq!(ended.unwrap().value.written, 10);
    assert_eq!(std::fs::read_to_string(&path).unwrap(), lines_of(1..=10));
}

// ----- one file, one part -----

/// Writes three parts, and the file of the one with the number 1 is called like this.
async fn named(p: &Process, disk: &Disk, name: &str, at_once: usize) -> Result<Counts, Error> {
    let ended = p.job(Job::new("job", 1), async |cx| {
        let parts = cx.step("export").parts(async || Ok(vec![10, 20, 30]));
        let each = parts.each(at_once, async |part, first: i64| {
            let own = format!("{}.txt", part.number());
            let name = if part.number() == 1 { name } else { &own };
            let numbers = part.read(p.numbers(first..first + 3)).chunks(2);
            let lines = numbers.map(async |n| Ok(format!("{n}\n")));
            lines.write_to(disk.file(p, name)).await?;
            Ok(())
        });
        Ok(each.await?)
    });
    Ok(ended.await?.value)
}

/// The second of two parts with the same file would replace what the first one has written. By the next start that one is done, and nobody
/// would hear of it any more. So this start leaves a note.
#[tokio::test(start_paused = true)]
async fn r34_two_parts_with_the_same_file_are_refused_in_every_start() {
    for at_once in [1, 3] {
        for name in ["0.txt", "./0.txt", "../link/0.txt"] {
            let (sim, disk) = (Sim::new(1), Disk::new());
            let link = disk.folder().parent().unwrap().join("link");
            let name = name.replace("link", &format!("link-{at_once}-{}", std::process::id()));
            let link = link.with_file_name(format!("link-{at_once}-{}", std::process::id()));
            let _ = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(disk.folder(), &link).unwrap();
            let refused = async |start: &str| {
                let error = named(&sim.process(start), &disk, &name, at_once).await;
                let error = error.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
                let error = format!("{error:?}");
                assert!(
                    error.contains("is the file of step `export`, part 0 as well"),
                    "{error}"
                );
            };
            refused("a").await;
            // The others are done.
            let done: Vec<_> = sim.parts().iter().map(|part| part.done).collect();
            assert_eq!(done, [true, false, true]);
            refused("b").await;
            tokio::join!(refused("c"), refused("d"));
            assert_eq!(disk.text("0.txt"), Some(lines_of(10..13)));
            assert_eq!(disk.names(), ["0.txt", "2.txt"]);

            // A program that has it right goes on.
            let counts = named(&sim.process("e"), &disk, "1.txt", at_once).await;
            assert_eq!(counts.unwrap().written, 9);
            for (name, first) in [("0.txt", 10), ("1.txt", 20), ("2.txt", 30)] {
                assert_eq!(disk.text(name), Some(lines_of(first..first + 3)));
            }
            assert_eq!(disk.names().len(), 3);
            std::fs::remove_file(link).unwrap();
        }
    }
}

/// The first step can be done since an earlier start. A step that has failed can be tried once more, and has the same file then.
#[tokio::test(start_paused = true)]
async fn r34_two_steps_with_the_same_file_are_refused_in_every_start() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: Process| {
        p.job(Job::new("job", 1), async |cx| {
            let write = async |step: &str, name: &str| {
                let lines = cx.step(step).read(p.numbers(1..=3));
                let lines = lines.map(async |n| Ok(format!("{n}\n")));
                lines.write_to(disk.file(&p, name)).await
            };
            write("one", "a.txt").await?;
            p.point("between").await?;
            Ok(write("two", "a.txt").await?)
        })
        .await
    };
    let died = sim.process("a").on("between", 1, Fault::DieBefore);
    assert!(died.start(program).await.died());
    for start in ["b", "c"] {
        let error = sim.process(start).start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert!(format!("{error:?}").contains("is the file of step `one` as well"));
    }
    assert_eq!(disk.names(), ["a.txt"]);

    let (sim, disk) = (Sim::new(1), Disk::new());
    let process = sim.process("a");
    let twice = process.job(Job::new("job", 1), async |cx| {
        let fails = AtomicU32::new(0);
        let write = async || {
            let lines = cx.step("one").read(process.numbers(1..=5)).chunks(2);
            let lines = lines.map(async |n| match n {
                4 if fails.fetch_add(1, Relaxed) == 0 => Err("not now".into()),
                _ => Ok(format!("{n}\n")),
            });
            lines.write_to(disk.file(&process, "a.txt")).await
        };
        write().await.unwrap_err();
        Ok(write().await?)
    });
    assert_eq!(twice.await.unwrap().value.written, 5);
    assert_eq!(disk.text("a.txt"), Some(lines_of(1..=5)));
    assert_eq!(disk.names(), ["a.txt"]);
}

/// The name of the day is another one after midnight. The run goes on with the file that it has begun, which can be in another folder by
/// then, or not at all.
#[tokio::test(start_paused = true)]
async fn r34_a_file_keeps_its_name_as_long_as_the_run_is_open() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    half(&sim, &disk, "monday.txt", &called).await;
    for start in ["b", "c"] {
        let process = sim.process(start);
        let file = disk.file(&process, "tuesday.txt");
        let error = numbers(&process, file, 1..=10, &called).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        let error = format!("{error:?}");
        assert!(
            error.contains("a file called monday.txt, and now that is called tuesday.txt"),
            "{error}"
        );
    }
    let moved = Disk::new();
    let name = disk.names().remove(0);
    moved.put(&name, disk.bytes(&name).unwrap());
    let process = sim.process("d");
    let file = moved.file(&process, "monday.txt");
    drop(numbers(&process, file, 1..=10, &called).await.unwrap());
    assert_eq!(moved.text("monday.txt"), Some(lines_of(1..=10)));
    assert_eq!(moved.names(), ["monday.txt"]);
}

/// Some of the items would be in a file and some in the database, or somebody would get only the rest of them.
#[tokio::test(start_paused = true)]
async fn r28_a_part_cannot_change_between_a_file_and_something_else() {
    #[derive(Clone, Copy, PartialEq, Debug)]
    enum Does {
        File,
        Write,
        Send,
        SendEach,
        Tx,
        Run,
    }
    use Does::*;
    let program = async |p: &Process, disk: &Disk, does: Does| {
        let ended = p.job(Job::new("job", 1), async |cx| {
            let step = cx.step("step");
            let rows = async |tx: &mut SimTx, rows: &[String]| {
                for row in rows {
                    tx.insert("rows", row.trim().parse()?, "").await?;
                }
                Ok(())
            };
            let calls = async || p.point("called").await;
            match does {
                Tx => return Ok(step.tx(async |_| calls().await).await?),
                Run => return Ok(step.run(async |_| calls().await).await?),
                _ => {}
            }
            let lines = step.read(p.numbers(1..=7)).chunks(3);
            let lines = lines.map(async |n| Ok(format!("{n}\n")));
            match does {
                File => lines.write_to(disk.file(p, "a.txt")).await?,
                Write => lines.write(rows).await?,
                Send => {
                    lines
                        .send(Doubt::Resend, async |_, _| calls().await)
                        .await?
                }
                _ => {
                    let send = async |rows: &[String], _| {
                        calls().await?;
                        Ok(rows.iter().map(|_| Ok(())).collect())
                    };
                    lines.send_each(Doubt::Record, send).await?
                }
            };
            Ok(())
        });
        ended.await
    };
    for (first, then) in [
        (File, Write),
        (File, Send),
        (File, SendEach),
        (File, Tx),
        (File, Run),
        (Write, File),
        (Send, File),
    ] {
        let (sim, disk) = (Sim::new(1), Disk::new());
        // For a step that sends, this is the note about the second chunk.
        let died = sim.process("a").on("commit", 3, Fault::DieBefore);
        let died = died.start(async |p: Process| program(&p, &disk, first).await);
        assert!(died.await.died());
        let (rows, names) = (sim.keys("rows"), disk.names());
        let position = sim.parts()[0].position.clone();
        for start in ["b", "c"] {
            let process = sim.process(start);
            let error = program(&process, &disk, then).await.unwrap_err();
            assert_eq!(
                error.kind(),
                ErrorKind::Changed,
                "{first:?} {then:?}: {error:?}"
            );
            let is_called = process.points().iter().any(|point| point.name == "called");
            assert!(!is_called, "{first:?} {then:?}");
        }
        assert_eq!((sim.keys("rows"), disk.names()), (rows, names));
        assert_eq!(sim.parts()[0].position, position);
        // The program as it was goes on.
        drop(program(&sim.process("d"), &disk, first).await.unwrap());
        if first == File {
            assert_eq!(disk.text("a.txt"), Some(lines_of(1..=7)));
        }
    }
}

/// Every later version has to read this, so its form stays. What only a later version can have written is left alone.
#[tokio::test(start_paused = true)]
async fn r6_the_note_about_a_file_keeps_its_form() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    half(&sim, &disk, "numbers.txt", &called).await;
    let note = |sim: &Sim| sim.parts()[0].sending.clone().unwrap();
    let name = disk.names().remove(0);
    assert!(
        name.starts_with(".numbers.txt.1-dff10992cb9cd55a-0-"),
        "{name}"
    );
    let form = format!(r#"{{"name":"{name}","bytes":12,"fingerprint":"f0c08062985c2564"}}"#);
    assert_eq!(note(&sim).to_string(), format!(r#"{{"file":{form}}}"#));

    let process = sim
        .process("b")
        .on("give the file its name", 1, Fault::DieBefore);
    let program =
        async |p: Process| numbers(&p, disk.file(&p, "numbers.txt"), 1..=10, &called).await;
    assert!(process.start(program).await.died());
    let name = disk.names().remove(0);
    let form = format!(
        r#"{{"file":{{"name":"{name}","bytes":21,"fingerprint":"7dc7febc0ea1eedc","whole":true}}}}"#
    );
    assert_eq!(note(&sim).to_string(), form);
    // A source says the same of the file.
    let said = lines(disk.folder().join(&name)).describe().await.unwrap();
    assert_eq!(
        said,
        json!({ "file": { "bytes": 21, "fingerprint": "7dc7febc0ea1eedc" } })
    );

    let (sim, disk) = (Sim::new(1), Disk::new());
    named(&sim.process("a"), &disk, "0.txt", 1)
        .await
        .unwrap_err();
    let note = sim.parts()[1].sending.clone().unwrap();
    let name = note["file"]["name"].as_str().unwrap();
    assert!(name.starts_with(".0.txt.1-"), "{name}");
    let form = format!(
        r#"{{"file":{{"name":"{name}","bytes":0,"fingerprint":"","same_as":"step `export`, part 0"}}}}"#
    );
    assert_eq!(note.to_string(), form);
}

/// What a newer version has noted about the file can mean anything. So nobody touches that, and the other parts are done.
#[tokio::test(start_paused = true)]
async fn r6_a_file_of_a_newer_version_is_left_alone() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let died = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(
        died.start(async |p: Process| three(&p, &disk).await)
            .await
            .died()
    );
    let names = disk.names();
    let begun = sim.parts().iter().position(|part| part.seq > 0).unwrap();
    {
        // The newer one saves once more.
        let newer = sim.process("newer");
        let at = batchwright::store::StepId {
            run: 1,
            step: "export".into(),
        };
        sleep(Duration::from_secs(60)).await;
        newer
            .open("job", "1", &json!(null), 5, Duration::from_secs(30), false)
            .await
            .unwrap();
        let others: Vec<_> = (0..3).filter(|part| *part != begun as i32).collect();
        let taken = newer
            .take(&at, 5, 5, Duration::from_secs(30), &others, &[])
            .await;
        let batchwright::store::Take::Part(claim) = taken.unwrap() else {
            panic!("nobody has it");
        };
        let mut sending = claim.sending.clone().unwrap();
        sending["file"]["later"] = json!(1);
        let save = batchwright::store::Save {
            seq: claim.seq + 1,
            sending: Some(sending),
            ..Default::default()
        };
        let tx = newer.begin(&claim).await.unwrap();
        newer.commit(tx, &claim, &save).await.unwrap();
        newer.release(5).await.unwrap();
        newer.kill();
    }
    let left = names
        .iter()
        .find(|name| name.starts_with(&format!(".{begun}.")))
        .unwrap();
    let bytes = disk.bytes(left);
    for start in ["b", "c"] {
        let program = async |p: Process| three(&p, &disk).await;
        let error = sim.process(start).start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Tables, "{error:?}");
        assert!(format!("{error:?}").contains("a note about a file with `later`"));
        assert_eq!(sim.parts().iter().filter(|part| part.done).count(), 2);
        assert_eq!(disk.bytes(left), bytes);
    }
}

// ----- what is in the file -----

/// Runs a job with one step on a database of its own, and returns its counts.
async fn once<S, T>(
    source: S,
    turn: impl AsyncFn(S::Item) -> Result<Option<T>>,
    file: OutFile,
) -> Counts
where
    S: Source,
    T: AsRef<[u8]>,
{
    let (job, store) = (Job::new("job", 1), Memory::new());
    let report = job.run(&store, async |cx| {
        let items = cx.step("export").read(source).chunks(3).max_rejects(100);
        Ok(items.filter_map(turn).write_to(file).await?)
    });
    report.await.unwrap().value
}

/// A file is there whatever comes from the source, or whoever waits for it would think that nobody has run the job.
#[tokio::test]
async fn r34_an_input_without_items_makes_a_file() {
    type File = fn(OutFile) -> OutFile;
    let cases: [(File, &str); 4] = [
        (|file| file, ""),
        (|file| file.header("id\n"), "id\n"),
        (
            |file| file.footer(|counts| format!("{} rows", counts.written)),
            "0 rows",
        ),
        (|file| file.header("[").between(",").footer(|_| "]"), "[]"),
    ];
    let inputs: [(Vec<i64>, u64); 3] = [(vec![], 0), (vec![7; 5], 0), (vec![-1; 6], 6)];
    for (make, text) in cases {
        for (input, rejected) in &inputs {
            let disk = Disk::new();
            let path = disk.folder().join("numbers.txt");
            let turn = async |n: i64| match n {
                7 => Ok(None::<String>),
                _ => Err("a bad one".into()),
            };
            let source = list("numbers", input.clone());
            let counts = once(source, turn, make(OutFile::new(path))).await;
            assert_eq!((counts.written, counts.rejected), (0, *rejected));
            assert_eq!(disk.text("numbers.txt").as_deref(), Some(text));

            // A packed file is none without anything in it.
            let path = disk.folder().join("numbers.gz");
            let source = list("numbers", input.clone());
            once(source, turn, make(OutFile::new(path)).pack(gzip)).await;
            let packed = lines(disk.folder().join("numbers.gz"));
            let packed = packed.unpack(|file| Ok(MultiGzDecoder::new(file)));
            let read = once(
                packed,
                async |line| Ok(Some(line)),
                OutFile::new(disk.folder().join("x")),
            );
            assert_eq!(read.await.read, u64::from(!text.is_empty()));
            assert_eq!(disk.text("x").as_deref(), Some(text.trim_end()));
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Order {
    id: i64,
    name: String,
    amount: Option<i64>,
}

/// What a job writes is what the sources of this crate read, in every format, packed or not, and however much goes into a save.
#[tokio::test]
async fn r34_every_format_is_read_back() {
    let name = |id: i64| match id % 5 {
        0 => "the \"big\" one".into(),
        1 => "two\nlines, and a comma".into(),
        2 => "김 é".into(),
        _ => format!("n{id}"),
    };
    let orders: Vec<_> = (1..=11)
        .map(|id| Order {
            id,
            name: name(id),
            amount: (id % 3 > 0).then_some(id * 100),
        })
        .collect();
    let disk = Disk::new();
    let path = disk.folder().join("orders");
    let source = || list("orders", orders.clone());
    for packed in [None, Some(false), Some(true)] {
        let pack = |file: OutFile| match packed {
            None => file,
            Some(false) => file.pack(gzip),
            Some(true) => file.pack(|bytes| Ok(zstd::encode_all(bytes, 0)?)),
        };
        // Reads the rows back and writes each as a line, which is easy to compare.
        macro_rules! is_read_back {
            ($source:expr) => {
                let source = $source;
                let back = disk.folder().join("back");
                let turn = async |order: Order| Ok(Some(json_line(&order)?));
                let counts = match packed {
                    None => once(source, turn, OutFile::new(&back)).await,
                    Some(false) => {
                        let source = source.unpack(|file| Ok(MultiGzDecoder::new(file)));
                        once(source, turn, OutFile::new(&back)).await
                    }
                    Some(true) => {
                        let source = source.unpack(|file| Ok(zstd::Decoder::new(file)?));
                        once(source, turn, OutFile::new(&back)).await
                    }
                };
                assert_eq!((counts.written, counts.rejected), (11, 0));
                let all: Vec<_> = orders
                    .iter()
                    .map(|order| json_line(order).unwrap())
                    .collect();
                assert_eq!(disk.bytes("back"), Some(all.concat()));
            };
        }
        let file = pack(OutFile::new(&path).header("id,name,amount\n"));
        once(source(), async |order| Ok(Some(csv_line(&order)?)), file).await;
        is_read_back!(csv::<Order>(&path));

        let file = pack(OutFile::new(&path));
        once(source(), async |order| Ok(Some(json_line(&order)?)), file).await;
        is_read_back!(json_lines::<Order>(&path));

        let file = OutFile::new(&path)
            .header("[\n")
            .between(",")
            .footer(|_| "]\n");
        once(
            source(),
            async |order| Ok(Some(json_line(&order)?)),
            pack(file),
        )
        .await;
        is_read_back!(json_array::<Order>(&path));

        #[derive(Serialize, Deserialize)]
        struct Short {
            id: i64,
            amount: i64,
        }
        let turn = async |Order { id, amount, .. }: Order| {
            Ok(Some(format!("{id:>4}{:<8}", amount.unwrap_or_default())))
        };
        let file = OutFile::new(&path).between("\n").footer(|_| "\n");
        once(source(), turn, pack(file)).await;
        let file = fixed_width::<Short>(&path, [("id", 4), ("amount", 8)]);
        let back = OutFile::new(disk.folder().join("back"));
        let turn = async |row: Short| Ok(Some(json_line(&row)?));
        let counts = match packed {
            None => once(file, turn, back).await,
            Some(false) => {
                let file = file.unpack(|file| Ok(MultiGzDecoder::new(file)));
                once(file, turn, back).await
            }
            Some(true) => {
                let file = file.unpack(|file| Ok(zstd::Decoder::new(file)?));
                once(file, turn, back).await
            }
        };
        assert_eq!((counts.written, counts.rejected), (11, 0));
        let amount = |order: &Order| order.amount.unwrap_or_default();
        let all = orders
            .iter()
            .map(|order| format!("{{\"id\":{},\"amount\":{}}}\n", order.id, amount(order)));
        assert_eq!(disk.text("back"), Some(all.collect()));
    }
}

/// Each save is a packed file of its own. So whoever goes on needs nothing of how the one before has packed.
#[tokio::test(start_paused = true)]
async fn r34_each_save_is_a_packed_file() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let packed = Arc::new(Mutex::new(vec![]));
    let program = async |p: Process| {
        let packed = Arc::clone(&packed);
        let file = disk.file(&p, "numbers.gz").header("numbers\n");
        let file = file
            .footer(|counts| format!("{}\n", counts.written))
            .pack(move |bytes| {
                packed
                    .lock()
                    .unwrap()
                    .push(String::from_utf8(bytes.into())?);
                gzip(bytes)
            });
        numbers(&p, file, 1..=6, &AtomicUsize::new(0)).await
    };
    let died = sim.process("a").on("commit", 2, Fault::DieBefore);
    assert!(died.start(program).await.died());
    sim.process("b").start(program).await.completed();
    // The last chunk has no items.
    let expected = ["numbers\n1\n2\n3\n", "4\n5\n6\n", "4\n5\n6\n", "6\n"];
    assert_eq!(*packed.lock().unwrap(), expected);
    let (bytes, mut text) = (disk.bytes("numbers.gz").unwrap(), String::new());
    MultiGzDecoder::new(&bytes[..])
        .read_to_string(&mut text)
        .unwrap();
    assert_eq!(text, "numbers\n1\n2\n3\n4\n5\n6\n6\n");
    let members =
        [expected[0], expected[1], expected[3]].map(|text| gzip(text.as_bytes()).unwrap());
    assert_eq!(bytes, members.concat());
}

/// One half of the file would be packed, and the other one not. Nobody could read that, so a program that does this now is refused in every
/// start. Once everything is written nothing comes into the file any more.
#[tokio::test(start_paused = true)]
async fn r28_a_file_is_not_packed_in_one_half_only() {
    for first in [false, true] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let program = async |p: Process, is_packed: bool| {
            let file = disk.file(&p, "a.gz");
            let file = if is_packed { file.pack(gzip) } else { file };
            numbers(&p, file, 1..=10, &called).await
        };
        let as_it_began = async |p: Process| program(p, first).await;
        let changed = async |p: Process| program(p, !first).await;
        let died = sim.process("a").on("commit", 2, Fault::DieAfter);
        assert!(died.start(as_it_began).await.died());
        let (names, calls) = (disk.names(), called.load(Relaxed));
        let note = sim.parts()[0].sending.clone().unwrap();
        assert_eq!(
            note["file"]["packed"],
            if first { json!(true) } else { json!(null) }
        );
        for start in ["b", "c"] {
            let error = sim.process(start).start(changed).await.error();
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            assert!(
                format!("{error:?}").contains("only packed in one half"),
                "{error:?}"
            );
            assert_eq!((disk.names(), called.load(Relaxed)), (names.clone(), calls));
        }
        let died = sim
            .process("d")
            .on("give the file its name", 1, Fault::DieBefore);
        assert!(died.start(as_it_began).await.died());
        sim.process("e").start(changed).await.completed();
        let bytes = disk.bytes("a.gz").unwrap();
        let text = if first {
            std::io::read_to_string(MultiGzDecoder::new(&bytes[..])).unwrap()
        } else {
            String::from_utf8(bytes).unwrap()
        };
        assert_eq!(text, lines_of(1..=10));
    }
}

// ----- settings of the step -----

/// The third bad item is one too many. What was read before it is in the file, so every start ends at the same one, and with a higher limit
/// the run goes on.
#[tokio::test(start_paused = true)]
async fn r21_what_comes_before_one_bad_item_too_many_is_in_the_file() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: &Process, most: u64| {
        p.job(Job::new("job", 1), async |cx| {
            let numbers = cx.step("export").read(p.numbers(1..=10)).chunks(4);
            let lines = numbers
                .max_rejects(most)
                .at_once(3)
                .map(async |n| match n % 3 {
                    0 => Err("not this one".into()),
                    _ => Ok(format!("{n}")),
                });
            let file = disk.file(p, "a.json").header("[").between(",");
            Ok(lines.write_to(file.footer(|_| "]")).await?)
        })
        .await
    };
    for start in ["a", "b"] {
        let error = program(&sim.process(start), 2).await.unwrap_err();
        assert!(
            format!("{error:?}").contains("the item at 9 failed"),
            "{error:?}"
        );
        let part = &sim.parts()[0];
        assert_eq!((&part.position, part.counts.rejected), (&Some(8.into()), 2));
        let bytes = part.sending.as_ref().unwrap()["file"]["bytes"].as_u64();
        assert_eq!(bytes, Some("[1,2,4,5,7,8".len() as u64));
        assert_eq!(disk.text("a.json"), None);
    }
    let counts = program(&sim.process("c"), 3).await.unwrap().value;
    assert_eq!((counts.read, counts.written, counts.rejected), (10, 7, 3));
    assert_eq!(disk.text("a.json").as_deref(), Some("[1,2,4,5,7,8,10]"));
}

/// With too few records nothing is saved, so the next start can read another source. Nobody finds a file that is not one.
#[tokio::test(start_paused = true)]
async fn r28_an_input_that_is_too_short_makes_no_file() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: &Process, last: i64| {
        p.job(Job::new("job", 1), async |cx| {
            let numbers = cx.step("export").read(p.numbers(1..=last)).chunks(3);
            let lines = numbers.at_least(5).map(async |n| Ok(format!("{n}\n")));
            Ok(lines.write_to(disk.file(p, "a.txt")).await?)
        })
        .await
    };
    for start in ["a", "b"] {
        let error = program(&sim.process(start), 4).await.unwrap_err();
        assert!(format!("{error:?}").contains("the source has 4 records"));
        assert_eq!((sim.parts()[0].seq, disk.names().len()), (0, 0));
    }
    drop(program(&sim.process("c"), 7).await.unwrap());
    assert_eq!(disk.text("a.txt"), Some(lines_of(1..=7)));
}

/// That it was refused before because of its file is saved for a part, and it has read nothing so far.
#[tokio::test(start_paused = true)]
async fn r28_a_part_that_was_refused_is_still_asked_how_much_there_is() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |start: &str, name: &str, last: i64| {
        let p = &sim.process(start);
        let ended = p.job(Job::new("job", 1), async |cx| {
            let write = async |step: &str, name: &str, last: i64| {
                let numbers = cx.step(step).read(p.numbers(1..=last)).chunks(3);
                let lines = numbers.at_least(5).map(async |n| Ok(format!("{n}\n")));
                lines.write_to(disk.file(p, name)).await
            };
            write("one", "a.txt", 5).await?;
            Ok(write("two", name, last).await?)
        });
        ended.await.map(drop)
    };
    let error = program("a", "a.txt", 7).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    for start in ["b", "c"] {
        let error = program(start, "b.txt", 4).await.unwrap_err();
        assert!(format!("{error:?}").contains("the source has 4 records"));
        assert_eq!(disk.names(), ["a.txt"]);
    }
    program("d", "b.txt", 7).await.unwrap();
    assert_eq!(disk.text("b.txt"), Some(lines_of(1..=7)));
}

/// The functions in front of it work as they do for a step that writes to the database.
#[tokio::test(start_paused = true)]
async fn r30_the_settings_of_a_step_count_for_a_file_as_well() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let process = sim.process("a");
    let chunks = Mutex::new(vec![]);
    let ended = process.job(Job::new("job", 1), async |cx| {
        let numbers = cx.step("export").read(process.numbers(1..=9));
        let numbers = numbers.chunks(100).or_after(Duration::from_secs(10));
        let slow = numbers.at_once(2).filter_map(async |n| {
            sleep(Duration::from_secs(4)).await;
            Ok((n != 5).then_some(n))
        });
        let lines = slow.map_chunk(async |all: Vec<i64>| {
            chunks.lock().unwrap().push(all.len());
            Ok(all
                .iter()
                .map(|n| Ok(format!("{n}\n").into_bytes()))
                .collect())
        });
        Ok(lines.write_to(disk.file(&process, "a.txt")).await?)
    });
    assert_eq!(ended.await.unwrap().value.written, 8);
    assert!(chunks.lock().unwrap().len() > 1);
    let expected = lines_of((1..=9).filter(|n| *n != 5));
    assert_eq!(disk.text("a.txt"), Some(expected));

    let refused = process.job(Job::new("job", 2), async |cx| {
        let lines = cx.step("export").read(list("lines", vec!["a".to_string()]));
        Ok(lines
            .max_in_doubt(1)
            .write_to(disk.file(&process, "b.txt"))
            .await?)
    });
    let error = refused.await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
}

/// A source hears of each save, and of the last one when the part is done.
#[tokio::test(start_paused = true)]
async fn r26_a_source_hears_what_is_in_the_file() {
    type Heard = Arc<Mutex<Vec<(i64, bool)>>>;
    #[derive(Clone)]
    struct Hears(Heard, Sim);
    struct HearsReader(i64, Hears);
    impl Source for Hears {
        type Item = String;
        type Position = i64;
        type Reader = HearsReader;
        async fn describe(&self) -> Result<serde_json::Value> {
            Ok("numbers".into())
        }
        async fn open(&self, after: Option<i64>) -> Result<HearsReader> {
            Ok(HearsReader(after.unwrap_or(0), self.clone()))
        }
    }
    impl batchwright::Reader for HearsReader {
        type Item = String;
        type Position = i64;
        async fn next(&mut self) -> Result<Option<batchwright::Record<String, i64>>> {
            self.0 += 1;
            Ok((self.0 <= 7).then(|| (Ok(format!("{}\n", self.0)), self.0)))
        }
        async fn saved(&mut self, position: &i64) -> Result<()> {
            let (heard, sim) = (&self.1.0, &self.1.1);
            heard.lock().unwrap().push((*position, sim.parts()[0].done));
            Ok(())
        }
    }
    let (sim, disk) = (Sim::new(1), Disk::new());
    let (process, heard) = (sim.process("a"), Heard::default());
    let source = Hears(Arc::clone(&heard), sim.clone());
    let ended = process.job(Job::new("job", 1), async |cx| {
        let lines = cx.step("export").read(source.clone()).chunks(3);
        Ok(lines.write_to(disk.file(&process, "a.txt")).await?)
    });
    assert_eq!(ended.await.unwrap().value.written, 7);
    assert_eq!(*heard.lock().unwrap(), [(3, false), (6, false), (7, true)]);
}

// ----- how a run goes on -----

/// Everything that is done to a file is a part of writing, and each save is one chunk.
#[tokio::test(start_paused = true)]
async fn r38_the_time_of_a_file_is_that_of_writing() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let process = sim.process("a");
    let file = disk.file(&process, "a.txt");
    let report = numbers(&process, file, 1..=10, &called).await.unwrap();
    let times = report.steps[0].times;
    let files = [
        "make",
        "create",
        "write",
        "look at",
        "give the file its name",
    ];
    let points = process.points();
    let count = points.iter().filter(|p| files.contains(&p.name)).count();
    assert!(
        times.write > Duration::from_millis(count as u64 / 2),
        "{times:?}"
    );
    assert_eq!((times.chunks, times.tries), (4, 0));
}

/// Nobody has to wait for a lease after a stop, and once everything is written the rest is done in spite of it.
#[tokio::test(start_paused = true)]
async fn r29_a_file_is_gone_on_with_after_a_stop() {
    for (point, nth, saved) in [
        ("write", 1, 3),
        ("write", 2, 6),
        ("copy what was saved to", 1, 3),
        ("write", 4, 10),
        ("give the file its name", 1, 10),
    ] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
        if point.starts_with("copy") {
            let first = sim.process("z").on("write", 1, Fault::Stop);
            assert_eq!(
                first.start(program).await.error().kind(),
                ErrorKind::Stopped
            );
        }
        let process = sim.process("a").on(point, nth, Fault::Stop);
        let ended = process.start(program).await;
        if saved == 10 {
            ended.completed();
        } else {
            assert_eq!(ended.error().kind(), ErrorKind::Stopped, "{point}");
            let part = &sim.parts()[0];
            let least = if point.starts_with("copy") { 6 } else { saved };
            assert_eq!(part.counts.written, least, "{point}");
            assert_eq!(disk.names().len(), 1, "{point}");
            let before = sim.elapsed();
            sim.process("b").start(program).await.completed();
            assert!(sim.elapsed() - before < Duration::from_secs(1), "{point}");
        }
        assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10)), "{point}");
        assert_eq!(disk.names(), ["a.txt"], "{point}");
    }
}

/// Each owner copies what was saved, and then the file of the one before goes away. So however often the run is gone on with, no more than
/// two of them take room on the disk. The copy is on the disk before anything comes behind it.
#[tokio::test(start_paused = true)]
async fn r34_the_file_of_the_last_owner_goes_away_with_the_first_save() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
    let died = sim.process("a").on("write", 2, Fault::DieBefore);
    assert!(died.start(program).await.died());
    let first = disk.names();
    let died = sim.process("b").on("write", 1, Fault::DieBefore);
    assert!(died.start(program).await.died());
    let mut names = disk.names();
    names.retain(|name| !first.contains(name));
    assert_eq!((first.len(), names.len()), (1, 1));
    let died = sim.process("c").on("write", 2, Fault::DieBefore);
    assert!(died.clone().start(program).await.died());
    let left = disk.names();
    assert_eq!(left.len(), 1);
    assert!(left != first && left != names);

    let points: Vec<_> = died.points().iter().map(|point| point.name).collect();
    let on_disk = "wait until the disk has";
    let order = [
        "copy what was saved to",
        on_disk,
        "write",
        on_disk,
        "wait until the disk has the names in",
        "look at",
        "begin",
        "commit",
        "delete",
        "delete",
    ];
    let begin = points.iter().position(|point| *point == order[0]).unwrap();
    let rest = points[begin..].iter().filter(|point| **point != "beat");
    assert_eq!(rest.copied().take(order.len()).collect::<Vec<_>>(), order);
    sim.process("d").start(program).await.completed();
    assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10)));
}

/// The one who only gives the file its name deletes what the others have left as well.
#[tokio::test(start_paused = true)]
async fn r34_what_was_left_goes_away_although_only_the_name_was_missing() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
    let died = sim.process("a").on("commit", 3, Fault::DieAfter);
    assert!(died.start(program).await.died());
    let died = sim
        .process("b")
        .on("give the file its name", 1, Fault::DieBefore);
    let died = died.on("delete", 1, Fault::FailBefore(Cause::Other));
    assert!(died.start(program).await.died());
    assert_eq!(disk.names().len(), 2);
    sim.process("c").start(program).await.completed();
    assert_eq!(disk.names(), ["a.txt"]);
}

/// A large file is copied in pieces, and a start that is asked to stop does not wait for the last one.
#[tokio::test(start_paused = true)]
async fn r29_a_start_stops_in_the_middle_of_a_copy() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: Process| {
        p.job(Job::new("job", 1), async |cx| {
            let numbers = cx.step("export").read(p.numbers(1..=4)).chunks(1);
            let lines = numbers.map(async |n| Ok(vec![b'0' + n as u8; 1 << 20]));
            Ok(lines.write_to(disk.file(&p, "a.txt")).await?)
        })
        .await
    };
    let died = sim.process("a").on("commit", 3, Fault::DieAfter);
    assert!(died.start(program).await.died());
    let first = disk.names();
    let process = sim
        .process("b")
        .on("copy what was saved to", 1, Fault::Stop);
    let error = process.start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    let copies = process
        .points()
        .into_iter()
        .filter(|point| point.name.starts_with("copy"));
    assert_eq!(copies.count(), 1);
    assert_eq!(disk.names(), first);
    sim.process("c").start(program).await.completed();
    let bytes = disk.bytes("a.txt").unwrap();
    assert_eq!(bytes.len(), 4 << 20);
    assert!(
        bytes
            .chunks(1 << 20)
            .zip(b"1234")
            .all(|(all, n)| all.iter().all(|b| b == n))
    );
}

/// The disk takes 25 minutes for each piece of the file. All of them together take longer than the hour in which something has to be saved, and
/// every start would have to begin with them. A disk that stands still is given up all the same.
#[tokio::test(start_paused = true)]
async fn r15_a_large_file_is_copied_for_as_long_as_it_takes() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: Process| {
        let (path, process) = (disk.folder().join("a.txt"), p.clone());
        let file = OutFile::new(path).asks(move |what, _| {
            let process = process.clone();
            Box::pin(async move {
                if ["copy what was saved to", "read"].contains(&what) {
                    sleep(Duration::from_secs(25 * 60)).await;
                }
                process.point(what).await
            })
        });
        p.job(Job::new("job", 1), async |cx| {
            let numbers = cx.step("export").read(p.numbers(1..=4)).chunks(1);
            let lines = numbers.map(async |n| Ok(vec![b'0' + n as u8; 1 << 20]));
            Ok(lines.write_to(file.clone()).await?)
        })
        .await
    };
    let died = sim.process("a").on("commit", 3, Fault::DieAfter);
    assert!(died.start(program).await.died());

    let before = sim.elapsed();
    let hangs = sim
        .process("b")
        .on("copy what was saved to", 2, Fault::HangBefore);
    let error = hangs.start(program).await.error();
    assert_eq!(error.kind(), ErrorKind::Stalled, "{error:?}");
    let took = (sim.elapsed() - before).as_secs() / 60;
    assert!((85..=86).contains(&took), "{took}");

    // Three pieces are copied, and then the next owner compares four of them.
    let died = sim
        .process("c")
        .on("give the file its name", 1, Fault::DieBefore);
    assert!(died.start(program).await.died());
    sim.process("d").start(program).await.completed();
    assert!(sim.elapsed() - before > Duration::from_secs(4 * 3600));
    assert_eq!(disk.bytes("a.txt").map(|bytes| bytes.len()), Some(4 << 20));
}

/// Giving the run up deletes nothing, and the next round begins with a file of its own. What the first one has left does no harm there.
#[tokio::test(start_paused = true)]
async fn r5_a_file_is_written_anew_in_the_next_round() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    disk.put("numbers.txt", "old");
    half(&sim, &disk, "numbers.txt", &called).await;
    let first = disk.names().remove(0);
    let program =
        async |p: Process| numbers(&p, disk.file(&p, "numbers.txt"), 1..=10, &called).await;
    let operator = sim.process("operator");
    sleep(Duration::from_secs(60)).await;
    operator.abandon("job", "1").await.unwrap();
    for start in ["b", "c"] {
        let error = sim.process(start).start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Abandoned, "{error:?}");
    }
    assert_eq!(disk.names(), [first.clone(), "numbers.txt".into()]);
    assert_eq!(disk.text("numbers.txt").as_deref(), Some("old"));

    operator.again("job", "1").await.unwrap();
    let died = sim.process("d").on("commit", 2, Fault::DieAfter);
    assert!(died.start(program).await.died());
    assert_eq!(disk.names().len(), 3);
    sim.process("e").start(program).await.completed();
    assert_eq!(disk.text("numbers.txt"), Some(lines_of(1..=10)));
    assert_eq!(disk.names(), [first, "numbers.txt".into()]);
}

/// The process stands still when everything is written. Meanwhile the run is given up, and the next round writes the file. When the process
/// wakes up it asks whether the part is still its own, before it gives its file the name.
#[tokio::test(start_paused = true)]
async fn r5_a_process_of_an_earlier_round_does_not_replace_the_file() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let first = sim.process("a").on("commit", 4, Fault::FreezeAfter(200));
    let others = async {
        sleep(Duration::from_secs(60)).await;
        let operator = sim.process("operator");
        operator.abandon("job", "1").await.unwrap();
        operator.again("job", "1").await.unwrap();
        let process = sim.process("b");
        let file = disk.file(&process, "a.txt");
        drop(numbers(&process, file, 11..=20, &called).await.unwrap());
    };
    let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
    let (ended, ()) = tokio::join!(first.start(program), others);
    assert_eq!(ended.error().kind(), ErrorKind::Abandoned);
    assert!(sim.elapsed() >= Duration::from_secs(200));
    assert_eq!(disk.text("a.txt"), Some(lines_of(11..=20)));
}

/// It stands still right before it makes its file, so the next owner does not find that. It does not hear at once that the part is not its own
/// any more. So it asks, before it saves the name of a file that nobody would look after.
#[tokio::test(start_paused = true)]
async fn r34_a_process_that_wakes_up_leaves_no_file_behind() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let frozen = sim.process("a").on("create", 1, Fault::FreezeBefore(200));
    let frozen = frozen.on("beat", 2, Fault::HangBefore);
    let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
    let next = async {
        sleep(Duration::from_secs(1)).await;
        sim.process("b").start(program).await.completed();
    };
    let (frozen, ()) = tokio::join!(frozen.start(program), next);
    frozen.completed();
    assert!(sim.elapsed() >= Duration::from_secs(200));
    assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10)));
    assert_eq!(disk.names(), ["a.txt"]);
}

/// Somebody gives the run up while the step is at work. Nothing more is saved, and no file gets the name.
#[tokio::test(start_paused = true)]
async fn r5_a_run_that_is_given_up_gives_no_file_its_name() {
    let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
    let process = sim.process("a");
    let path = disk.folder().join("numbers.txt");
    let operator = sim.process("operator");
    let times = Arc::new(AtomicUsize::new(0));
    let file = OutFile::new(path).asks(move |what, _| {
        let (operator, times) = (operator.clone(), Arc::clone(&times));
        Box::pin(async move {
            if what == "write" && times.fetch_add(1, Relaxed) == 2 {
                operator.abandon("job", "1").await?;
            }
            Ok(())
        })
    });
    let error = numbers(&process, file, 1..=10, &called).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Abandoned, "{error:?}");
    assert_eq!(disk.text("numbers.txt"), None);
}

/// The step counts as done without a result. No file is there under the name, and no item is in doubt because of it.
#[tokio::test(start_paused = true)]
async fn r4_a_job_goes_on_without_a_file_that_cannot_be_written() {
    for is_dropped in [false, true] {
        let (sim, disk) = (Sim::new(1), Disk::new());
        let program = async |p: Process| {
            p.job(Job::new("job", 1), async |cx| {
                let lines = cx.step("export").read(p.numbers(1..=10)).chunks(3);
                let lines = lines.map(async |n| Ok(format!("{n}\n")));
                let path = disk.folder().join("a.txt");
                let file = troubled(path, "write", 3, |_| Err(is_full()));
                if let Err(error) = lines.write_to(file).await {
                    if is_dropped {
                        return Err(error.into());
                    }
                    cx.go_on_without(error).await?;
                }
                p.point("goes on").await?;
                Ok(cx.step("after").tx(async |_| Ok(())).await?)
            })
            .await
        };
        if is_dropped {
            sim.process("a").start(program).await.error();
            sim.process("operator")
                .drop_step("job", "1", "export")
                .await
                .unwrap();
            let program = async |p: Process| {
                let job = p.job(Job::new("job", 1), async |cx| {
                    Ok(cx.step("after").tx(async |_| Ok(())).await?)
                });
                job.await
            };
            sim.process("b").start(program).await.completed();
        } else {
            let died = sim.process("a").on("goes on", 1, Fault::DieBefore);
            assert!(died.start(program).await.died());
            sim.process("b").start(program).await.completed();
        }
        assert!(sim.completed() && sim.rejects().is_empty());
        let part = &sim.parts()[0];
        assert_eq!((part.counts.written, part.counts.in_doubt), (6, 0));
        assert!(part.sending.is_none());
        assert_eq!(disk.text("a.txt"), None);
    }
}

/// A panic of the function for the footer or of the one that packs is an error of it. Nothing of this save counts, and the program goes on
/// once it is repaired.
#[tokio::test(start_paused = true)]
async fn r34_a_panic_of_a_function_of_the_file_ends_the_step() {
    for (what, saved) in [("footer", [9, 9]), ("pack", [3, 6])] {
        let (sim, disk) = (Sim::new(1), Disk::new());
        let program = async |p: Process, is_broken: bool| {
            let packs = AtomicUsize::new(0);
            let file = disk.file(&p, "a.txt").footer(move |_| {
                assert!(!is_broken || what != "footer", "no ink");
                "end"
            });
            let file = file.pack(move |bytes| {
                let is_first = packs.fetch_add(1, Relaxed) == 0;
                assert!(!is_broken || what != "pack" || is_first, "no ink");
                Ok(bytes.into())
            });
            numbers(&p, file, 1..=10, &AtomicUsize::new(0)).await
        };
        for (start, saved) in ["a", "b"].into_iter().zip(saved) {
            let ended = AssertUnwindSafe(program(sim.process(start), true));
            assert!(ended.catch_unwind().await.is_err(), "the panic goes on");
            let failure = sim.starts().pop().and_then(|start| start.failure);
            let why = "step `export`: cannot write its file: the function panicked: no ink";
            assert_eq!(failure.as_deref(), Some(why), "{what}");
            assert_eq!(sim.parts()[0].counts.written, saved, "{what}");
        }
        drop(program(sim.process("c"), false).await.unwrap());
        assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10) + "end"));
        assert_eq!(disk.names(), ["a.txt"]);
    }
}

/// The first process stands still right before the file gets its name. Meanwhile another one is done with the run, and the run of the next day
/// has replaced the file. When the first one wakes up, it does not put its own file there.
#[tokio::test(start_paused = true)]
async fn r34_a_process_that_wakes_up_does_not_replace_a_newer_file() {
    for what in ["give the file its name", "write"] {
        let (sim, disk, called) = (Sim::new(1), Disk::new(), AtomicUsize::new(0));
        let program = async |p: Process| numbers(&p, disk.file(&p, "a.txt"), 1..=10, &called).await;
        let first = sim.process("a").on(what, 1, Fault::FreezeBefore(100));
        let others = async {
            sleep(Duration::from_secs(1)).await;
            sim.process("b").start(program).await.completed();
            assert_eq!(disk.text("a.txt"), Some(lines_of(1..=10)));
            disk.put("a.txt", "of the next day");
        };
        let (ended, ()) = tokio::join!(first.start(program), others);
        // For this one the run is completed as well.
        ended.completed();
        assert!(sim.elapsed() >= Duration::from_secs(100));
        assert_eq!(disk.text("a.txt").as_deref(), Some("of the next day"));
        assert_eq!(disk.names(), ["a.txt"]);
    }
}

/// A step inside of a part has a file of its own as well, and is gone on with like any other.
#[tokio::test(start_paused = true)]
async fn r34_a_step_inside_of_a_part_writes_a_file() {
    let (sim, disk) = (Sim::new(1), Disk::new());
    let program = async |p: Process| {
        p.job(Job::new("job", 1), async |cx| {
            let days = cx.step("days").parts(async || Ok(vec![10, 20]));
            let each = days.each(2, async |part, first: i64| {
                let day = part.number();
                let lines = part
                    .step("export")
                    .read(p.numbers(first..first + 5))
                    .chunks(2);
                let lines = lines.map(async |n| Ok(format!("{n}\n")));
                lines.write_to(disk.file(&p, &format!("{day}.txt"))).await?;
                part.step("note")
                    .tx(async |tx| tx.insert("days", first, "").await)
                    .await?;
                Ok(())
            });
            Ok(each.await?)
        })
        .await
    };
    let died = sim.process("a").on("commit", 3, Fault::DieAfter);
    assert!(died.start(program).await.died());
    let report = sim.process("b").start(program).await.ok();
    assert_eq!(report.value.written, 10);
    assert_eq!(disk.text("0.txt"), Some(lines_of(10..15)));
    assert_eq!(disk.text("1.txt"), Some(lines_of(20..25)));
    assert_eq!((disk.names().len(), sim.keys("days").len()), (2, 2));
}
