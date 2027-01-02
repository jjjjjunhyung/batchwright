//! Jobs whose process dies at every moment, on real databases (R39). What such a test finds is in `testing.rs`. This is about what only a
//! server can do: it undoes the transactions of the dead and lets their leases run out.
//!
//! `BATCHWRIGHT_PG`, `BATCHWRIGHT_MYSQL`, `BATCHWRIGHT_MARIADB` and `BATCHWRIGHT_MONGODB` are the addresses of the servers. Without one
//! of them its tests are skipped.

mod my;

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::mysql::{Mysql, MysqlTx};
use batchwright::postgres::{Pg, PgTx};
use batchwright::store::Store;
use batchwright::testing::{Crash, at_every_crash, chunks};
use batchwright::{Cx, Job, Part, Result, list};
use batchwright_testkit::conformance::{Database, new_name, server};
use futures_util::FutureExt;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use my::My;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, MySqlPool, PgPool, QueryBuilder};
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::time::Duration;
use tokio::sync::Barrier;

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

async fn said(test: impl AsyncFn(Crash) -> Result<()>) -> String {
    let tested = AssertUnwindSafe(at_every_crash(test)).catch_unwind().await;
    *tested
        .expect_err("nothing was found")
        .downcast()
        .expect("it is a text")
}

/// Longer than all of this takes, also if the computer has much else to do. So it shows if anybody has waited for it.
const LEASE: Duration = Duration::from_secs(20 * 60);

/// Writes the rows of two files at the same time, and looks that no start has waited for the lease of a dead one.
async fn import<S: Store + Clone>(
    store: &S,
    crash: &Crash,
    write: impl AsyncFn(&mut S::Tx, &[i64]) -> Result<()>,
) -> Result<()> {
    let job = async |cx: Cx<S::Tx>| {
        let parts = async || Ok(vec![10, 20]);
        let each = async |part: Part<S::Tx>, first: i64| {
            let new = part.read(list("rows", vec![first, first + 1, first + 2]));
            let new = new.chunks(2).write(async |tx, rows| write(tx, rows).await);
            new.await.map(drop).map_err(Into::into)
        };
        cx.step("files").parts(parts).each(2, each).await?;
        Ok(())
    };
    let program = async || {
        // One that wants to be alone would wait for a dead one as well.
        let import = Job::new("import", crash.number()).alone().lease(LEASE);
        import.run(store, job).await
    };
    let _ = crash.run(program).await?;
    let run = store.find("import", &crash.number().to_string()).await?;
    let run = run.ok_or("there is no run")?;
    // In MongoDB the first of the two is from the clock of this computer, and can be a little ahead.
    let ended = run.ended_at.ok_or("it is open")?;
    let took = ended.duration_since(run.created_at).unwrap_or_default();
    assert!(took < LEASE, "{took:?}");
    Ok(())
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
        let crashes = at_every_crash(async |crash| {
            sqlx::query("truncate rows").execute(store.pool()).await?;
            import(&store, &crash, insert).await?;
            let rows = sqlx::query_scalar("select id from rows order by id");
            let rows: Vec<i64> = rows.fetch_all(store.pool()).await?;
            assert_eq!(rows, [10, 11, 12, 20, 21, 22]);
            Ok(())
        });
        assert!(crashes.await > 30);
        Ok(())
    })
    .await
}

/// As `main` does it. Then nothing at all is left of a dead process, also not its connections.
#[tokio::test]
async fn r39_a_program_can_connect_by_itself() -> Result<()> {
    on_postgres(async |store| {
        let options = store.pool().connect_options();
        let crashes = at_every_crash(async |crash| {
            sqlx::query("truncate rows").execute(store.pool()).await?;
            let program = async || {
                let store = Pg::new(PgPool::connect_lazy_with((*options).clone()));
                let job = async |cx: Cx<PgTx>| {
                    let new = cx.step("load").read(list("rows", vec![1, 2, 3]));
                    new.write(async |tx, rows| insert(tx, rows).await).await?;
                    Ok(())
                };
                let job = Job::new("import", crash.number()).run(&store, job);
                job.await.map(drop)
            };
            crash.run(program).await?;
            let rows = sqlx::query_scalar("select count(*) from rows");
            let rows: i64 = rows.fetch_one(store.pool()).await?;
            assert_eq!(rows, 3);
            Ok(())
        });
        assert!(crashes.await > 10);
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

on_both! {
    r39_mysql_undoes_what_the_dead_has_not_saved
    r39_a_program_can_connect_to_mysql_by_itself
    r39_finds_rows_over_another_connection_to_mysql
    r39_finds_a_table_without_transactions
    r39_one_chunk_on_mysql
}

fn insert_into(table: &str, rows: &[i64]) -> QueryBuilder<sqlx::MySql> {
    let mut insert = QueryBuilder::new(format!("insert into `{table}` (id) "));
    insert.push_values(rows, |mut row, id| {
        row.push_bind(*id);
    });
    insert
}

/// A store without rows of an earlier crash, in a table that takes each of them as often as it comes.
async fn with_twins(db: &My, engine: &str) -> Mysql {
    db.run(format!(
        "create table twins (id bigint not null) engine = {engine}"
    ))
    .await;
    db.process().await
}

async fn twins(db: &My) -> Result<Vec<i64>> {
    let rows = sqlx::query_scalar("select id from twins order by id");
    Ok(rows.fetch_all(&db.pool).await?)
}

/// The server notices that the process is gone. If anything of it was left, its rows would be there twice, or the next one could not write
/// them.
async fn r39_mysql_undoes_what_the_dead_has_not_saved(db: &My) {
    let store = db.process().await;
    let crashes = at_every_crash(async |crash| {
        db.run("delete from `rows`").await;
        let write = async |tx: &mut MysqlTx, rows: &[i64]| {
            insert_into("rows", rows).build().execute(&mut **tx).await?;
            Ok(())
        };
        import(&store, &crash, write).await?;
        assert_eq!(db.rows().await, [10, 11, 12, 20, 21, 22]);
        Ok(())
    });
    assert!(crashes.await > 30);
}

async fn r39_a_program_can_connect_to_mysql_by_itself(db: &My) {
    let crashes = at_every_crash(async |crash| {
        db.run("delete from `rows`").await;
        let program = async || {
            let store = Mysql::new(MySqlPool::connect_lazy_with(db.options.clone()));
            let job = async |cx: Cx<MysqlTx>| {
                let new = cx.step("load").read(list("rows", vec![1, 2, 3]));
                new.write(async |tx, rows| {
                    insert_into("rows", rows).build().execute(&mut **tx).await?;
                    Ok(())
                })
                .await?;
                Ok(())
            };
            let job = Job::new("import", crash.number()).run(&store, job);
            job.await.map(drop)
        };
        crash.run(program).await?;
        assert_eq!(db.rows().await, [1, 2, 3]);
        Ok(())
    });
    assert!(crashes.await > 10);
}

/// The same mistake as with PostgreSQL.
async fn r39_finds_rows_over_another_connection_to_mysql(db: &My) {
    let store = with_twins(db, "innodb").await;
    let text = said(async |crash| {
        db.run("delete from twins").await;
        let job = async |cx: Cx<MysqlTx>| {
            let new = cx.step("load").read(list("rows", vec![1_i64, 2, 3]));
            let write = async |_: &mut MysqlTx, rows: &[i64]| {
                insert_into("twins", rows)
                    .build()
                    .execute(store.pool())
                    .await?;
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let _ = crash
            .run(async || Job::new("import", crash.number()).run(&store, job).await)
            .await?;
        assert_eq!(twins(db).await?, [1, 2, 3]);
        Ok(())
    })
    .await;
    let when = "the process died right before the 1st chunk of `load` was saved.";
    assert!(
        text.contains(when) && text.contains("left: [1, 1, 2, 2, 3]"),
        "{text}"
    );
}

/// The writer does all as it should, but the server cannot undo what is in this table. The engine does not see that, and neither does a
/// test without a crash.
async fn r39_finds_a_table_without_transactions(db: &My) {
    let store = with_twins(db, "myisam").await;
    let text = said(async |crash| {
        db.run("delete from twins").await;
        let job = async |cx: Cx<MysqlTx>| {
            let new = cx.step("load").read(list("rows", vec![1_i64, 2, 3]));
            let write = async |tx: &mut MysqlTx, rows: &[i64]| {
                insert_into("twins", rows)
                    .build()
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let _ = crash
            .run(async || Job::new("import", crash.number()).run(&store, job).await)
            .await?;
        assert_eq!(twins(db).await?, [1, 2, 3]);
        Ok(())
    })
    .await;
    let when = "the process died right before the 1st chunk of `load` was saved.";
    assert!(
        text.contains(when) && text.contains("left: [1, 1, 2, 2, 3]"),
        "{text}"
    );
}

async fn r39_one_chunk_on_mysql(db: &My) {
    let store = db.process().await;
    for first in [1, 11] {
        let work = async |cx: Cx<MysqlTx>| {
            let new = cx
                .step("load")
                .read(list("rows", vec![first, first + 1, first + 2]));
            let write = async |tx: &mut MysqlTx, rows: &[i64]| {
                insert_into("rows", rows).build().execute(&mut **tx).await?;
                Ok(())
            };
            new.chunks(2).write(write).await?;
            Ok(())
        };
        let run = chunks(&store, 1, work).await.expect("the step is right");
        assert_eq!(
            (run.counts.read, run.counts.written, run.at_work),
            (2, 2, 0)
        );
    }
    assert_eq!(db.rows().await, [1, 2, 11, 12]);
}

#[tokio::test]
async fn r39_mongodb_undoes_what_the_dead_has_not_saved() -> Result<()> {
    on_mongodb(async |store, database| {
        let rows = database.collection::<Document>("rows");
        let crashes = at_every_crash(async |crash| {
            rows.delete_many(doc! {}).await?;
            let write = async |tx: &mut MongoTx, new: &[i64]| {
                let new = new.iter().map(|id| doc! { "_id": id });
                rows.insert_many(new).session(&mut **tx).await?;
                Ok(())
            };
            import(&store, &crash, write).await?;
            assert_eq!(rows.count_documents(doc! {}).await?, 6);
            Ok(())
        });
        assert!(crashes.await > 30);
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

/// One part is saved, and the other one has written its row by then. That row is free again at once.
#[tokio::test]
async fn r39_chunks_leaves_no_lock_in_mongodb() -> Result<()> {
    on_mongodb(async |store, database| {
        let rows = database.collection::<Document>("rows");
        let both = Barrier::new(2);
        let work = async |cx: Cx<MongoTx>| {
            let parts = cx.step("files").parts(async || Ok(vec![1, 2]));
            let each = async |part: Part<MongoTx>, id: i64| {
                let write = async |tx: &mut MongoTx, new: &[i64]| {
                    let row = doc! { "_id": new[0] };
                    rows.insert_one(row).session(&mut **tx).await?;
                    both.wait().await;
                    Ok(())
                };
                part.read(list("rows", vec![id])).write(write).await?;
                Ok(())
            };
            parts.each(2, each).await?;
            Ok(())
        };
        let run = chunks(&store, 1, work).await?;
        assert_eq!((run.counts.written, run.state.as_str()), (1, "abandoned"));
        let saved = rows.find_one(doc! {}).await?.ok_or("no row")?;
        let other = 3 - saved.get_i64("_id")?;
        let insert =
            doc! { "insert": "rows", "documents": [{ "_id": other }], "maxTimeMS": 30_000 };
        let inserted = database.run_command(insert).await?;
        assert_eq!(inserted.get_i32("n"), Ok(1), "{inserted}");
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
