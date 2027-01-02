//! 0.1.0 writes no files, and does not know the note about one (R34). So whatever its program does in this step, it leaves the part alone,
//! and the other one goes on.

use batchwright::{OutFile, fatal, mongodb::Mongo, postgres::Pg, store};
use batchwright_old as old;
use batchwright_upgrade::{Mongodb, Postgres, Server};
use sqlx::postgres::PgConnectOptions;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// What a program of 0.1.0 can do in a step.
const WAYS: [&str; 7] = [
    "write",
    "write_each",
    "send",
    "send_each",
    "parts",
    "tx",
    "run",
];

/// Writes the numbers up to 7 into a file, two with each save.
async fn export<S: store::Store + Clone>(
    store: &S,
    file: &OutFile,
    last: i64,
) -> Result<(), batchwright::Error> {
    let job = batchwright::Job::new("job", 1);
    let ended = job.run(store, async |cx| {
        let page = async |after: Option<i64>| Ok((after.unwrap_or(0) + 1..=7).collect());
        let numbers = batchwright::pages("n", page, |n| *n);
        let lines = cx.step("export").read(numbers).chunks(2);
        let lines = lines.map(async |n| match n > last {
            true => Err(fatal("the power fails")),
            false => Ok(format!("{n}\n")),
        });
        Ok(lines.write_to(file.clone()).await.map(drop)?)
    });
    ended.await.map(drop)
}

/// The same step in a program of 0.1.0. Returns its error, and whether it has done anything.
async fn old_start<S: old::store::Store + Clone>(store: &S, way: &str) -> (old::ErrorKind, bool) {
    let is_called = AtomicBool::new(false);
    let call = || -> old::Result<()> {
        is_called.store(true, Relaxed);
        Ok(())
    };
    let ended = old::Job::new("job", 1).run(store, async |cx| {
        let step = cx.step("export");
        let page = async |after: Option<i64>| Ok((after.unwrap_or(0) + 1..=7).collect());
        let numbers = old::pages("n", page, |n| *n);
        let results = |all: &[i64]| all.iter().map(|_| Ok(())).collect();
        match way {
            "tx" => step.tx(async |_| call()).await?,
            "run" => step.run(async |_| call()).await?,
            "parts" => {
                let parts = step.parts(async || Ok(vec![1]));
                let each = parts.each(1, async |_, _: i64| call());
                each.await.map(drop)?;
            }
            "write" => {
                let write = async |_: &mut _, _: &[i64]| call();
                step.read(numbers).write(write).await.map(drop)?;
            }
            "write_each" => {
                let write = async |_: &mut _, all: &[i64]| {
                    call()?;
                    Ok(results(all))
                };
                step.read(numbers).write_each(write).await.map(drop)?;
            }
            "send" => {
                let send = async |_: &[i64], _| call();
                let sent = step.read(numbers).send(old::Doubt::Resend, send);
                sent.await.map(drop)?;
            }
            _ => {
                let send = async |all: &[i64], _| {
                    call()?;
                    Ok(results(all))
                };
                let sent = step.read(numbers).send_each(old::Doubt::Record, send);
                sent.await.map(drop)?;
            }
        }
        Ok(())
    });
    let error = ended.await.expect_err("it knows nothing of files");
    (error.kind(), is_called.into_inner())
}

async fn leaves_alone<N, O>(new: N, old: O, name: &str)
where
    N: store::Store + Clone,
    O: old::store::Store + Clone,
{
    let path = std::env::temp_dir().join(format!("{name}.txt"));
    let _ = std::fs::remove_file(&path);
    let file = OutFile::new(&path);
    let error = export(&new, &file, 4).await.expect_err("the power fails");
    assert_eq!(error.kind(), batchwright::ErrorKind::Function, "{error:?}");
    for way in WAYS {
        let (kind, is_called) = old_start(&old, way).await;
        let expected = [old::ErrorKind::Changed, old::ErrorKind::Tables];
        assert!(expected.contains(&kind), "{way}: {kind:?}");
        assert!(!is_called, "{way}");
    }
    let run = new.find("job", "1").await.unwrap().expect("it was begun");
    assert_eq!((&*run.state, run.counts.written), ("open", 4));
    export(&new, &file, 7).await.expect("it goes on");
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "1\n2\n3\n4\n5\n6\n7\n"
    );
    std::fs::remove_file(path).unwrap();
}

/// A name that no other test has.
fn name() -> String {
    format!("batchwright_file_{}", std::process::id())
}

#[tokio::test]
async fn r34_0_1_0_leaves_a_part_alone_that_writes_a_file_in_postgresql() {
    let Ok(address) = std::env::var("BATCHWRIGHT_PG") else {
        return eprintln!("left out: BATCHWRIGHT_PG is not set");
    };
    let server = Postgres::connect(&address).await.unwrap();
    let place = server.make(&name()).await.unwrap();
    let options: PgConnectOptions = address.parse().unwrap();
    let options = options.database(&place.database);
    let pool = || sqlx::PgPool::connect_lazy_with(options.clone());
    let new = Pg::new(pool());
    new.prepare().await.unwrap();
    let old = old::postgres::Pg::new(pool());
    leaves_alone(new, old, &format!("{}_pg", name())).await;
    server.remove(&place).await.unwrap();
}

#[tokio::test]
async fn r34_0_1_0_leaves_a_part_alone_that_writes_a_file_in_mongodb() {
    let Ok(address) = std::env::var("BATCHWRIGHT_MONGODB") else {
        return eprintln!("left out: BATCHWRIGHT_MONGODB is not set");
    };
    let server = Mongodb::connect(&address).await.unwrap();
    let place = server.make(&name()).await.unwrap();
    let new = Mongo::connect(&address, &place.database).await.unwrap();
    new.prepare().await.unwrap();
    let old = old::mongodb::Mongo::connect(&address, &place.database)
        .await
        .unwrap();
    leaves_alone(new, old, &format!("{}_mongodb", name())).await;
    server.remove(&place).await.unwrap();
}
