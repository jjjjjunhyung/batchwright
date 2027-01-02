//! Files that a job writes (R34).

use batchwright::memory::Memory;
use batchwright::store::{Cause, Store};
use batchwright::{
    Counts, Cx, Doubt, Error, ErrorKind, Job, OutFile, Report, Result, Source, csv, csv_line,
    fixed_width, json_array, json_line, json_lines, lines, list,
};
use batchwright_testkit::disk::{Disk, Names};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::io::{self, Read, Write};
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

#[test]
fn r34_every_item_is_in_the_file_once_whatever_happens() {
    for (processes, seeds, pairs) in [(1, 1..=2, 500), (2, 1..=1, 500)] {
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
        explorer
            .seeds(seeds)
            .processes(processes)
            .pairs(pairs)
            .run();
    }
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
    for (processes, pairs) in [(1, 300), (2, 300)] {
        let clean = disk.clone();
        let explorer = Explorer::new(program, check).setup(move |_| clean.clear());
        explorer.processes(processes).pairs(pairs).run();
    }
}
