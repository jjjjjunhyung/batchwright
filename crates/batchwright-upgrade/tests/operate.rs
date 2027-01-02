//! What an operator sees of runs that 0.1.0 has worked on, and how its starts count: the rules R37 and R40.
//!
//! `BATCHWRIGHT_PG` and `BATCHWRIGHT_MONGODB` are the addresses of servers on which this makes databases of its own.

use batchwright::mongodb::Mongo;
use batchwright::operate::operate_into;
use batchwright::postgres::{Pg, pool_options};
use batchwright::store::Store;
use batchwright::{ErrorKind, Job};
use batchwright_old as old;
use batchwright_upgrade::{Mongodb, Postgres, Server};
use serde_json::{Value, json};
use sqlx::postgres::PgConnectOptions;

/// The same job for both versions. One of its three items is a bad one. Unless it `works`, its second step fails.
macro_rules! start_by {
    ($name:ident, $version:ident) => {
        async fn $name<S: $version::store::Store + Clone>(
            store: &S,
            job: $version::Job,
            works: bool,
        ) -> $version::Result<$version::Report<()>, $version::Error> {
            let work = async |cx: $version::Cx<S::Tx>| {
                let fetch = |after: Option<i64>| async move {
                    Ok((after.unwrap_or(0) + 1..=3).collect::<Vec<i64>>())
                };
                let items = cx.step("load").read($version::pages("n", fetch, |n| *n));
                let items = items.max_rejects(1).map(async |n| match n {
                    2 => Err("it is broken".into()),
                    n => Ok(n),
                });
                items.write(async |_, _| Ok(())).await?;
                let mails = async |_| match works {
                    true => Ok(()),
                    false => Err("there is no file".into()),
                };
                cx.step("mails").run(mails).await?;
                Ok(())
            };
            job.run(store, work).await
        }
    };
}

start_by!(by_old, old);
start_by!(by_new, batchwright);

/// The code of a command, its output and its errors.
async fn said(store: &impl Store, args: &str) -> (u8, String, String) {
    let args = args.split(' ').map(Into::into).collect();
    let (mut out, mut errors) = (vec![], vec![]);
    let code = operate_into(store, args, &mut out, &mut errors).await;
    let [out, errors] = [out, errors].map(|text| String::from_utf8(text).expect("it is UTF-8"));
    (code, out, errors)
}

/// The output of one that does not fail.
async fn shown(store: &impl Store, args: &str) -> String {
    let (code, out, errors) = said(store, args).await;
    assert_eq!((code, &*errors), (0, ""), "{args}: {out}");
    out
}

/// The tables are those that 0.1.0 has made.
async fn an_operator_looks<O, S>(old: &O, new: &S)
where
    O: old::store::Store + Clone,
    S: Store + Clone,
{
    let of_old = |key: &str| old::Job::new("import", key).params(&1);
    let of_new = |key: &str| Job::new("import", key).params(&1).max_starts(3);
    let done = by_old(old, of_old("done"), true).await;
    assert!(done.is_ok(), "{done:?}");
    // The first one saves something, and the last one has other parameters. That one ends as failed as well.
    for _ in 0..3 {
        let error = by_old(old, of_old("fails"), false).await.unwrap_err();
        assert_eq!(error.kind(), old::ErrorKind::Function);
    }
    let others = of_old("fails").params(&2);
    let error = by_old(old, others, true).await.unwrap_err();
    assert_eq!(error.kind(), old::ErrorKind::Changed);
    by_old(old, of_old("lost"), false).await.unwrap_err();
    old.abandon("import", "lost").await.expect("it is open");

    let (code, _, errors) = said(new, "runs").await;
    assert!(
        code == 1 && errors.contains("the command `prepare`"),
        "{errors}"
    );
    shown(new, "prepare").await;

    let runs = shown(new, "runs --json").await;
    let runs = runs.lines().map(serde_json::from_str);
    let runs: Vec<Value> = runs.collect::<Result<_, _>>().expect("they are JSON");
    let seen = runs.iter().map(|run| {
        let counts = ["starts", "read", "written", "rejected", "left_out"];
        let counts = counts.map(|name| run[name].as_u64().expect("it is a number"));
        (&run["key"], &run["state"], counts)
    });
    let [done, fails, lost] = ["done", "fails", "lost"].map(|key| json!(key));
    let [completed, open, abandoned] = ["completed", "open", "abandoned"].map(|state| json!(state));
    assert_eq!(
        seen.collect::<Vec<_>>(),
        [
            (&lost, &abandoned, [1, 3, 2, 1, 0]),
            (&fails, &open, [4, 3, 2, 1, 0]),
            (&done, &completed, [1, 3, 2, 1, 0]),
        ]
    );
    let text = shown(new, "show import fails").await;
    for what in [
        "import fails: failed ",
        "The last 3 starts that have begun came to nothing",
        "was begun with",
        "step `mails` failed: there is no file",
        "load   done, 3 read, 2 written, 1 set aside",
        "mails  not done",
    ] {
        assert!(text.contains(what), "{what}: {text}");
    }
    let text = shown(new, "rejects import done").await;
    assert!(
        text.contains("its function has failed: it is broken"),
        "{text}"
    );
    shown(new, "check --late import=1h").await;
    let (code, out, _) = said(new, "check --idle 0s --unclean --late export=1h").await;
    let lines: Vec<_> = out
        .lines()
        .filter_map(|line| line.split([',', ':']).nth(1))
        .collect();
    assert_eq!(code, 2);
    assert_eq!(
        lines,
        [
            " no run of export was completed in the last 1 hour",
            " nobody works on import fails",
            " import done",
        ]
    );

    // A report about what 0.1.0 has done.
    let report = by_new(new, of_new("done"), false)
        .await
        .expect("it is done");
    assert!(report.already_completed && !report.is_clean());
    assert_eq!((report.counts.written, report.counts.rejected), (2, 1));

    // What 0.1.0 calls failed counts, also if it was refused. But nobody knows when 0.1.0 has unblocked a run.
    for _ in 0..2 {
        let error = by_new(new, of_new("fails"), true).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::GivenUp);
        assert!(format!("{error:?}").contains("was begun with"), "{error:?}");
        old.unblock("import", "fails").await.expect("it is open");
    }
    shown(new, "unblock import fails").await;
    let report = by_new(new, of_new("fails"), true)
        .await
        .expect("it goes on");
    assert_eq!((report.counts.written, report.counts.rejected), (2, 1));
    // For 0.1.0 this is a run like any other, and so is one that a command has begun anew.
    let done = by_old(old, of_old("fails"), false)
        .await
        .expect("it is done");
    assert!(done.already_completed);
    shown(new, "again import lost --yes").await;
    let done = by_old(old, of_old("lost"), true)
        .await
        .expect("it can begin");
    assert!(!done.already_completed);
    assert_eq!(shown(new, "delete 0s --yes").await, "deleted 4 runs\n");
    assert_eq!(shown(new, "runs").await, "there are none\n");
}

fn name() -> String {
    format!("upgrade_{:x}_operate", std::process::id())
}

#[tokio::test]
async fn r40_an_operator_sees_runs_of_0_1_0_in_postgresql() {
    let Ok(address) = std::env::var("BATCHWRIGHT_PG") else {
        eprintln!("left out: BATCHWRIGHT_PG is not set");
        return;
    };
    let server = Postgres::connect(&address).await.expect("no server");
    let place = server.make(&name()).await.expect("no database");
    let options: PgConnectOptions = address.parse().expect("no address");
    let pool = pool_options().connect_lazy_with(options.database(&place.database));
    let old = old::postgres::Pg::new(pool.clone());
    old.prepare().await.expect("no tables");
    an_operator_looks(&old, &Pg::new(pool.clone())).await;
    pool.close().await;
    server.remove(&place).await.expect("it is there");
}

#[tokio::test]
async fn r40_an_operator_sees_runs_of_0_1_0_in_mongodb() {
    let Ok(address) = std::env::var("BATCHWRIGHT_MONGODB") else {
        eprintln!("left out: BATCHWRIGHT_MONGODB is not set");
        return;
    };
    let server = Mongodb::connect(&address).await.expect("no server");
    let place = server.make(&name()).await.expect("no database");
    let old = old::mongodb::Mongo::connect(&address, &place.database);
    let old = old.await.expect("no server");
    old.prepare().await.expect("no collections");
    let new = Mongo::connect(&address, &place.database)
        .await
        .expect("no server");
    an_operator_looks(&old, &new).await;
    server.remove(&place).await.expect("it is there");
}
