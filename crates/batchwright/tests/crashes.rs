//! Jobs whose process dies at every moment, on real databases (R39). What such a test finds is in `testing.rs`. This is about what only a
//! server can do: it undoes the transactions of the dead and lets their leases run out.
//!
//! `BATCHWRIGHT_PG` and `BATCHWRIGHT_MONGODB` are the addresses of the servers. Without one of them its tests are skipped.

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::postgres::{Pg, PgTx};
use batchwright::store::Store;
use batchwright::testing::{Crash, Fake, at_every_crash, chunks};
use batchwright::{Cx, Error, Job, Part, Result, list};
use batchwright_testkit::conformance::{new_name, server};
use futures_util::FutureExt;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, PgPool};
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::time::{Duration, Instant};

/// Runs a test in a database of its own, which goes away after that. Without a server it is skipped.
async fn on_postgres(test: impl AsyncFnOnce(Pg) -> Result<()>) -> Result<()> {
    let Some(address) = server("BATCHWRIGHT_PG") else {
        return Ok(());
    };
    let (address, name): (PgConnectOptions, _) = (address.parse()?, new_name());
    let few = PgPoolOptions::new().max_connections(1);
    let admin = few.connect_with(address.clone()).await?;
    let create = AssertSqlSafe(format!("create database {name}"));
    sqlx::query(create).execute(&admin).await?;
    let store = Pg::new(PgPool::connect_lazy_with(address.database(&name)));
    store.prepare().await?;
    let tables = "create table rows (id bigint primary key);
        create table twins (id bigint not null)";
    sqlx::raw_sql(tables).execute(store.pool()).await?;
    let tested = AssertUnwindSafe(test(store)).catch_unwind().await;
    let drop = AssertSqlSafe(format!("drop database {name} with (force)"));
    sqlx::query(drop).execute(&admin).await?;
    tested.unwrap_or_else(|panic| resume_unwind(panic))
}

async fn on_mongodb(test: impl AsyncFnOnce(Mongo, mongodb::Database) -> Result<()>) -> Result<()> {
    let Some(address) = server("BATCHWRIGHT_MONGODB") else {
        return Ok(());
    };
    let name = new_name();
    let store = Mongo::connect(&address, &name).await?;
    store.prepare().await?;
    let database = store.client().database(&name);
    for collection in ["rows", "twins"] {
        database.create_collection(collection).await?;
    }
    let tested = AssertUnwindSafe(test(store, database)).catch_unwind().await;
    let admin = Client::with_uri_str(&address).await?;
    admin.database(&name).drop().await?;
    tested.unwrap_or_else(|panic| resume_unwind(panic))
}

/// Runs the test with every crash, and looks that none of them waits for a lease, which takes 30 seconds.
async fn without_leases(test: impl AsyncFn(Crash) -> Result<()>) {
    let began = Instant::now();
    let crashes = at_every_crash(async |crash| {
        let (crash_is, began) = (crash.to_string(), Instant::now());
        test(crash).await?;
        let took = began.elapsed();
        assert!(took < Duration::from_secs(25), "{took:?} if {crash_is}");
        Ok(())
    });
    let crashes = crashes.await;
    println!("{crashes} crashes in {:?}", began.elapsed());
}

async fn said(test: impl AsyncFn(Crash) -> Result<()>) -> String {
    let tested = AssertUnwindSafe(at_every_crash(test)).catch_unwind().await;
    *tested
        .expect_err("nothing was found")
        .downcast()
        .expect("it is a text")
}

/// The rows of two files at the same time, then one number for all of them, then a mail.
async fn import<S: Store + Clone>(
    store: &S,
    crash: &Crash,
    write: impl AsyncFn(&mut S::Tx, &[i64]) -> Result<()>,
    sum: impl AsyncFn(&mut S::Tx) -> Result<i64>,
    mails: &Fake<String>,
) -> Result<(), Error> {
    let job = async |cx: Cx<S::Tx>| {
        let parts = async || Ok(vec![10, 20]);
        let each = async |part: Part<S::Tx>, first: i64| {
            let new = part
                .step("load")
                .read(list("rows", vec![first, first + 1, first + 2]));
            new.chunks(2)
                .write(async |tx, rows| write(tx, rows).await)
                .await?;
            Ok(())
        };
        cx.step("files").parts(parts).each(2, each).await?;
        let all = cx.step("sum").tx(async |tx| sum(tx).await).await?;
        let mail = async |again| match again && !mails.all().is_empty() {
            true => Ok(()),
            false => mails.send(&[format!("the sum is {all}")]).await,
        };
        cx.step("mail").run(mail).await?;
        Ok(())
    };
    // One that wants to be alone would wait for a dead one as well.
    let import = Job::new("import", crash.number()).alone();
    import.run(store, job).await.map(drop)
}

async fn insert(tx: &mut PgTx, rows: &[i64]) -> Result<()> {
    let insert = sqlx::query("insert into rows select * from unnest($1::bigint[])");
    insert.bind(rows).execute(&mut **tx).await?;
    Ok(())
}

/// If anything of a dead process was left, its rows would be there twice, or the next one could not write them.
#[tokio::test]
async fn r39_postgresql_undoes_what_the_dead_has_not_saved() -> Result<()> {
    on_postgres(async |store| {
        without_leases(async |crash| {
            sqlx::query("truncate rows").execute(store.pool()).await?;
            let mails = Fake::new();
            let sum = async |tx: &mut PgTx| {
                let sum = sqlx::query_scalar("select sum(id)::bigint from rows");
                Ok(sum.fetch_one(&mut **tx).await?)
            };
            let write = async |tx: &mut PgTx, rows: &[i64]| insert(tx, rows).await;
            crash
                .run(async || import(&store, &crash, write, sum, &mails).await)
                .await?;
            assert_eq!(mails.all(), ["the sum is 96"]);
            Ok(())
        })
        .await;
        Ok(())
    })
    .await
}

/// A writer that does not use its transaction. Without a crash nobody sees that.
#[tokio::test]
async fn r39_finds_rows_over_another_connection_to_postgresql() -> Result<()> {
    on_postgres(async |store| {
        let text = said(async |crash| {
            sqlx::query("truncate twins").execute(store.pool()).await?;
            let job = async |cx: Cx<PgTx>| {
                let new = cx.step("load").read(list("rows", vec![1_i64, 2, 3]));
                let write = async |_: &mut PgTx, rows: &[i64]| {
                    let insert =
                        sqlx::query("insert into twins select * from unnest($1::bigint[])");
                    insert.bind(rows).execute(store.pool()).await?;
                    Ok(())
                };
                new.chunks(2).write(write).await?;
                Ok(())
            };
            let _ = crash
                .run(async || Job::new("import", crash.number()).run(&store, job).await)
                .await?;
            let rows = sqlx::query_scalar("select id from twins order by id");
            let rows: Vec<i64> = rows.fetch_all(store.pool()).await?;
            assert_eq!(rows, [1, 2, 3]);
            Ok(())
        })
        .await;
        let when = "the process died right before the 1st chunk of `load` was saved.";
        assert!(
            text.contains(when) && text.contains("left: [1, 1, 2, 2, 3]"),
            "{text}"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn r39_one_chunk_on_postgresql() -> Result<()> {
    on_postgres(async |store| {
        for first in [1, 11] {
            let work = async |cx: Cx<PgTx>| {
                let new = cx
                    .step("load")
                    .read(list("rows", vec![first, first + 1, first + 2]));
                new.chunks(2)
                    .write(async |tx, rows| insert(tx, rows).await)
                    .await?;
                Ok(())
            };
            let run = chunks(&store, 1, work).await?;
            assert_eq!(
                (run.counts.read, run.counts.written, run.at_work),
                (2, 2, 0)
            );
        }
        let rows = sqlx::query_scalar("select id from rows order by id");
        let rows: Vec<i64> = rows.fetch_all(store.pool()).await?;
        assert_eq!(rows, [1, 2, 11, 12]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn r39_mongodb_undoes_what_the_dead_has_not_saved() -> Result<()> {
    on_mongodb(async |store, database| {
        let rows = database.collection::<Document>("rows");
        without_leases(async |crash| {
            rows.delete_many(doc! {}).await?;
            let mails = Fake::new();
            let sum = async |tx: &mut MongoTx| {
                let all = doc! { "$group": { "_id": null, "sum": { "$sum": "$_id" } } };
                let mut sums = rows.aggregate([all]).session(&mut **tx).await?;
                let sum = sums.next(&mut **tx).await.ok_or("no rows")??;
                Ok(sum.get_i64("sum")?)
            };
            let write = async |tx: &mut MongoTx, new: &[i64]| {
                let new = new.iter().map(|id| doc! { "_id": id });
                rows.insert_many(new).session(&mut **tx).await?;
                Ok(())
            };
            crash
                .run(async || import(&store, &crash, write, sum, &mails).await)
                .await?;
            assert_eq!(mails.all(), ["the sum is 96"]);
            Ok(())
        })
        .await;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn r39_finds_documents_without_the_session() -> Result<()> {
    on_mongodb(async |store, database| {
        let twins = database.collection::<Document>("twins");
        let text = said(async |crash| {
            twins.delete_many(doc! {}).await?;
            let job = async |cx: Cx<MongoTx>| {
                let new = cx.step("load").read(list("rows", vec![1_i64, 2, 3]));
                let write = async |_: &mut MongoTx, rows: &[i64]| {
                    twins
                        .insert_many(rows.iter().map(|row| doc! { "row": row }))
                        .await?;
                    Ok(())
                };
                new.chunks(2).write(write).await?;
                Ok(())
            };
            let _ = crash
                .run(async || Job::new("import", crash.number()).run(&store, job).await)
                .await?;
            assert_eq!(twins.count_documents(doc! {}).await?, 3);
            Ok(())
        })
        .await;
        let when = "the process died right before the 1st chunk of `load` was saved.";
        assert!(text.contains(when) && text.contains("left: 5"), "{text}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn r39_one_chunk_on_mongodb() -> Result<()> {
    on_mongodb(async |store, database| {
        let rows = database.collection::<Document>("rows");
        for first in [1, 11] {
            let work = async |cx: Cx<MongoTx>| {
                let new = cx
                    .step("load")
                    .read(list("rows", vec![first, first + 1, first + 2]));
                let write = async |tx: &mut MongoTx, new: &[i64]| {
                    let new = new.iter().map(|id| doc! { "_id": id });
                    rows.insert_many(new).session(&mut **tx).await?;
                    Ok(())
                };
                new.chunks(2).write(write).await?;
                Ok(())
            };
            let run = chunks(&store, 1, work).await?;
            assert_eq!(
                (run.counts.read, run.counts.written, run.at_work),
                (2, 2, 0)
            );
        }
        assert_eq!(rows.count_documents(doc! {}).await?, 4);
        Ok(())
    })
    .await
}
