//! How a start ends on a real database: after a panic, after the wish to stop, and while nobody answers. Every test runs on PostgreSQL, on
//! MongoDB, and with the feature `mysql` on MySQL and MariaDB, in a database of its own.
//!
//! `BATCHWRIGHT_PG`, `BATCHWRIGHT_MONGODB`, `BATCHWRIGHT_MYSQL` and `BATCHWRIGHT_MARIADB` are the addresses of the servers. Without one of
//! them its tests are skipped.

#[cfg(feature = "mysql")]
mod my;

use batchwright::mongodb::{Mongo, MongoTx};
#[cfg(feature = "mysql")]
use batchwright::mysql::{Mysql, MysqlTx};
use batchwright::postgres::{Pg, PgTx};
use batchwright::store::{RunQuery, StartInfo, Store};
use batchwright::{Cx, ErrorKind, Job, Part, Report, Result, pages};
#[cfg(feature = "mysql")]
use batchwright_testkit::conformance::Database;
use batchwright_testkit::conformance::{End, Line, new_name, server};
use batchwright_testkit::events::Events;
use futures_util::{FutureExt, TryStreamExt};
use mongodb::Client;
use mongodb::bson::{Document, doc};
use mongodb::options::{ClientOptions, ServerAddress};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions, PgPool};
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

const SECOND: Duration = Duration::from_secs(1);

/// A database that was made for one test.
trait Server: Sized {
    type Store: Store + Clone;

    /// Nothing if there is no server.
    async fn new() -> Option<Self>;

    /// The store of one more process, over a line that can be held up.
    async fn process(&self) -> (Self::Store, Line);

    /// Writes a row of the user. There cannot be two with the same number.
    async fn put(&self, tx: &mut <Self::Store as Store>::Tx, row: i64) -> Result<()>;

    /// Something in a transaction that takes a minute, if possible in the server.
    async fn hang(&self, tx: &mut <Self::Store as Store>::Tx) -> Result<()>;

    /// The rows of the user that were committed, in order.
    async fn rows(&self) -> Vec<i64>;

    async fn remove(self);
}

struct Postgres {
    server: PgPool,
    options: PgConnectOptions,
    name: String,
}

impl Server for Postgres {
    type Store = Pg;

    async fn new() -> Option<Self> {
        let options: PgConnectOptions = server("BATCHWRIGHT_PG")?.parse().expect("no address");
        let few = PgPoolOptions::new().max_connections(2);
        let server = few.connect_with(options.clone()).await.expect("no server");
        let name = new_name();
        let create = AssertSqlSafe(format!("create database {name}"));
        let created = sqlx::query(create).execute(&server).await;
        created.expect("no database");
        let options = options.database(&name);
        let pool = PgPool::connect_lazy_with(options.clone());
        Pg::new(pool.clone()).prepare().await.expect("no tables");
        let table = sqlx::query("create table rows (id bigint primary key)");
        table.execute(&pool).await.expect("no table");
        pool.close().await;
        Some(Postgres {
            server,
            options,
            name,
        })
    }

    async fn process(&self) -> (Pg, Line) {
        let line = Line::new(self.options.get_host(), self.options.get_port(), "COMMIT");
        let options = self.options.clone().host("127.0.0.1").port(line.port);
        let store = Pg::connect(options.to_url_lossy().as_str()).await;
        (store.expect("no connection"), line)
    }

    async fn put(&self, tx: &mut PgTx, row: i64) -> Result<()> {
        let insert = sqlx::query("insert into rows values ($1)").bind(row);
        insert.execute(&mut **tx).await?;
        Ok(())
    }

    async fn hang(&self, tx: &mut PgTx) -> Result<()> {
        let version = "select current_setting('server_version_num')::int";
        let version: i32 = sqlx::query_scalar(version).fetch_one(&mut **tx).await?;
        if version < 140_000 {
            // It would go on to its end, because such a server does not look whether its client is still there.
            sleep(60 * SECOND).await;
            return Ok(());
        }
        let sleeps = sqlx::query("select pg_sleep(60)");
        sleeps.execute(&mut **tx).await?;
        Ok(())
    }

    async fn rows(&self) -> Vec<i64> {
        let pool = PgPool::connect_lazy_with(self.options.clone());
        let rows = sqlx::query_scalar("select id from rows order by id").fetch_all(&pool);
        rows.await.expect("no rows")
    }

    async fn remove(self) {
        let drop = format!("drop database {} with (force)", self.name);
        let dropped = sqlx::query(AssertSqlSafe(drop)).execute(&self.server).await;
        dropped.expect("the database stays");
    }
}

struct MongoDb {
    address: String,
    client: Client,
    name: String,
}

impl Server for MongoDb {
    type Store = Mongo;

    async fn new() -> Option<Self> {
        let address = server("BATCHWRIGHT_MONGODB")?;
        let client = Client::with_uri_str(&address).await.expect("no client");
        let name = new_name();
        let store = Mongo::connect(&address, &name).await.expect("no store");
        store.prepare().await.expect("no collections");
        let rows = client.database(&name).create_collection("rows").await;
        rows.expect("no collection");
        Some(MongoDb {
            address,
            client,
            name,
        })
    }

    async fn process(&self) -> (Mongo, Line) {
        let options = ClientOptions::parse(&self.address).await;
        let server = &options.expect("no address").hosts[0];
        let ServerAddress::Tcp { host, port } = server else {
            panic!("the tests need a server with a port");
        };
        let line = Line::new(host, port.unwrap_or(27017), "commitTransaction");
        let near = format!("127.0.0.1:{}", line.port);
        let address = self.address.replace(&server.to_string(), &near);
        let and = if address.contains('?') { '&' } else { '?' };
        let address = format!("{address}{and}appName={}", self.name);
        let store = Mongo::connect(&address, &self.name).await;
        (store.expect("no store"), line)
    }

    async fn put(&self, tx: &mut MongoTx, row: i64) -> Result<()> {
        let rows = tx.client().database(&self.name).collection("rows");
        let insert = rows.insert_one(doc! { "_id": row });
        insert.session(&mut **tx).await?;
        Ok(())
    }

    async fn hang(&self, _: &mut MongoTx) -> Result<()> {
        sleep(60 * SECOND).await;
        Ok(())
    }

    async fn rows(&self) -> Vec<i64> {
        let rows = self.client.database(&self.name);
        let rows = rows.collection::<Document>("rows");
        let rows = rows.find(doc! {}).sort(doc! { "_id": 1 }).await;
        let rows: Vec<_> = rows.expect("no rows").try_collect().await.expect("no rows");
        rows.iter().map(|row| row.get_i64("_id").unwrap()).collect()
    }

    async fn remove(self) {
        // What a line that stands still has left open would block this for a minute.
        let admin = self.client.database("admin");
        let open = [
            doc! { "$currentOp": { "idleSessions": true } },
            doc! { "$match": { "appName": &self.name, "transaction": { "$exists": true } } },
            doc! { "$project": { "lsid": 1 } },
        ];
        let open = admin.aggregate(open).await.expect("no sessions");
        let open: Vec<_> = open.try_collect().await.expect("no sessions");
        if !open.is_empty() {
            let end = doc! { "killAllSessionsByPattern": open };
            let ended = admin.run_command(end).await;
            ended.expect("the transactions stay");
        }
        let dropped = self.client.database(&self.name).drop().await;
        dropped.expect("the database stays");
    }
}

/// A server of MySQL, and one of MariaDB.
#[cfg(feature = "mysql")]
struct MySql<const IS_MARIA: bool>(my::My);

#[cfg(feature = "mysql")]
impl<const IS_MARIA: bool> Server for MySql<IS_MARIA> {
    type Store = Mysql;

    async fn new() -> Option<Self> {
        let made = match IS_MARIA {
            true => my::mariadb().await,
            false => my::mysql().await,
        };
        made.map(MySql)
    }

    async fn process(&self) -> (Mysql, Line) {
        let (pool, line) = self.0.line(batchwright::mysql::pool_options());
        (Mysql::new(pool), line)
    }

    async fn put(&self, tx: &mut MysqlTx, row: i64) -> Result<()> {
        Database::put(&self.0, tx, row).await
    }

    async fn hang(&self, tx: &mut MysqlTx) -> Result<()> {
        let sleeps = sqlx::query("select sleep(60)");
        sleeps.execute(&mut **tx).await?;
        Ok(())
    }

    async fn rows(&self) -> Vec<i64> {
        Database::rows(&self.0).await
    }

    async fn remove(self) {
        Database::remove(self.0).await;
    }
}

/// Runs a test, and removes its database, also if the test has failed.
fn run<D: Server>(test: impl AsyncFnOnce(&D)) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("no runtime");
    runtime.block_on(async {
        let Some(db) = D::new().await else { return };
        let ended = AssertUnwindSafe(timeout(60 * SECOND, test(&db)));
        let ended = ended.catch_unwind().await;
        db.remove().await;
        match ended {
            Ok(ended) => ended.expect("the test did not come to an end"),
            Err(panic) => resume_unwind(panic),
        }
    });
}

macro_rules! on_all {
    ($($(#[$is:meta])* $test:ident)*) => {
        mod on_postgres {
            $(#[test] $(#[$is])* fn $test() { super::run(super::$test::<super::Postgres>); })*
        }
        mod on_mongodb {
            $(#[test] fn $test() { super::run(super::$test::<super::MongoDb>); })*
        }
        #[cfg(feature = "mysql")]
        mod on_mysql {
            $(#[test] fn $test() { super::run(super::$test::<super::MySql<false>>); })*
        }
        #[cfg(feature = "mysql")]
        mod on_mariadb {
            $(#[test] fn $test() { super::run(super::$test::<super::MySql<true>>); })*
        }
    };
}

on_all! {
    r14_the_other_parts_are_done_although_one_panics
    r32_a_start_says_soon_that_nobody_answers
    r29_a_transaction_that_hangs_is_cut_off
    r29_a_start_ends_in_time_although_nobody_answers
    r5_a_start_with_other_parameters_is_refused
}

/// The start that began last.
async fn last_start(store: &impl Store) -> StartInfo {
    let runs = store.runs(&RunQuery::new()).await.expect("no answer");
    runs[0].last_start.clone().expect("it has one")
}

/// Six starts with the same mistake in one part. In 0.1.0 each of them looked like a process that was killed, and after five of them the part
/// was given up.
async fn r14_the_other_parts_are_done_although_one_panics<D: Server>(db: &D) {
    let (store, _line) = db.process().await;
    let start = async |has_a_mistake: bool| {
        let work = async |cx: Cx<_>| {
            let files = cx
                .step("files")
                .parts(async || Ok(Vec::from_iter(0..6_i64)));
            let each = async |part: Part<_>, n: i64| {
                let write = part.read(pages(
                    "n",
                    async |after: Option<i64>| Ok(Vec::from_iter(after.is_none().then_some(n))),
                    |n: &i64| *n,
                ));
                let write = write.write(async |tx, items| {
                    db.put(tx, items[0]).await?;
                    assert!(!(has_a_mistake && n == 3), "a mistake in part 3");
                    Ok(())
                });
                write.await?;
                Ok(())
            };
            files.each(2, each).await?;
            Ok(())
        };
        let run = Job::new("job", "1").run(&store, work);
        AssertUnwindSafe(run).catch_unwind().await
    };
    for nth in 1..=6 {
        let began = Instant::now();
        let panic = start(true).await.expect_err("it has a mistake");
        let text = panic.downcast_ref::<&str>();
        assert_eq!(text, Some(&"a mistake in part 3"));
        assert_eq!(db.rows().await, [0, 1, 2, 4, 5], "after start {nth}");
        assert!(began.elapsed() < 2 * SECOND, "start {nth} has waited");
        let last = last_start(&store).await;
        assert_eq!(last.ending.as_deref(), Some("failed"));
        let why = last.failure.expect("why");
        let panicked = "the function panicked: a mistake in part 3";
        assert!(why.starts_with("step `files`, part 3"), "{why}");
        assert!(why.ends_with(panicked), "{why}");
    }
    let began = Instant::now();
    let report: Result<Report<()>, _> = start(false).await.expect("it is repaired");
    assert_eq!(report.expect("it is repaired").steps[0].counts.written, 6);
    assert!(began.elapsed() < SECOND, "it took {:?}", began.elapsed());
    assert_eq!(db.rows().await, [0, 1, 2, 3, 4, 5]);
}

/// With the settings as they are. In 0.1.0 this took some minutes.
async fn r32_a_start_says_soon_that_nobody_answers<D: Server>(db: &D) {
    let events = Events::new();
    let (store, line) = db.process().await;
    let page = async |after: Option<i64>| {
        let from = after.unwrap_or(0) + 1;
        Ok(Vec::from_iter((from..=40).take(10)))
    };
    let work = async |cx: Cx<_>| {
        let load = cx.step("load").read(pages("n", page, |n: &i64| *n));
        let write = async |tx: &mut _, items: &[i64]| {
            sleep(SECOND / 20).await;
            db.put(tx, items[0]).await
        };
        load.chunks(1).write(write).await?;
        Ok(())
    };
    let away = async {
        sleep(SECOND / 2).await;
        assert!(events.with("WARN").is_empty(), "{:?}", events.with("WARN"));
        line.end_after(0, End::Frozen);
        let since = Instant::now();
        while events.with("WARN").is_empty() {
            sleep(SECOND / 20).await;
        }
        line.thaw();
        since.elapsed()
    };
    let job = Job::new("job", "1").run(&store, work);
    let (ended, after) = tokio::join!(job, away);
    assert_eq!(ended.expect("it is back").steps[0].counts.written, 40);
    assert!(after < 10 * SECOND, "nobody heard of it for {after:?}");
    let said = events.with("WARN");
    assert!(said[0].contains("the database does not answer"), "{said:?}");
    assert_eq!(db.rows().await, Vec::from_iter(1..=40));
}

/// Its row is not there, and the next start goes on at once, although it writes the same one. It does not wait for the lease, which is 30
/// seconds, and neither for a statement that the server still works on.
async fn r29_a_transaction_that_hangs_is_cut_off<D: Server>(db: &D) {
    let (store, _line) = db.process().await;
    let hangs_now = Arc::new(Notify::new());
    let start = async |hangs: bool| {
        let work = async |cx: Cx<_>| {
            cx.step("one").tx(async |tx| db.put(tx, 1).await).await?;
            let two = async |tx: &mut _| {
                db.put(tx, 2).await?;
                match hangs {
                    true => {
                        hangs_now.notify_one();
                        db.hang(tx).await
                    }
                    false => Ok(()),
                }
            };
            Ok(cx.step("two").tx(two).await?)
        };
        // On a busy computer the last calls take a while, and each of them has a fortieth of this.
        let job = Job::new("job", "1").stop_within(6 * SECOND);
        // Nobody knows how long the first step takes on a busy computer.
        let (began, asked) = (Instant::now(), Arc::new(OnceLock::new()));
        let job = match hangs {
            true => {
                let (hangs_now, asked) = (Arc::clone(&hangs_now), Arc::clone(&asked));
                job.stop_on(async move {
                    hangs_now.notified().await;
                    asked.set(Instant::now()).expect("it is asked once");
                })
            }
            false => job,
        };
        let ended = job.run(&store, work).await;
        (ended, asked.get().unwrap_or(&began).elapsed())
    };
    let (ended, took) = start(true).await;
    let error = ended.expect_err("it hangs");
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert!(took < 7 * SECOND, "{took:?}");
    assert_eq!(db.rows().await, [1]);
    let last = last_start(&store).await;
    assert_eq!(last.ending.as_deref(), Some("stopped"));
    let why = "step `two` did not come to an end in time";
    assert!(last.failure.expect("why").contains(why));

    let (ended, took) = start(false).await;
    assert!(ended.is_ok(), "nothing is wrong with it: {ended:?}");
    assert!(took < 5 * SECOND, "{took:?}");
    assert_eq!(db.rows().await, [1, 2]);
}

/// The database goes away, and nobody waits for it after the wish to stop.
async fn r29_a_start_ends_in_time_although_nobody_answers<D: Server>(db: &D) {
    let (store, line) = db.process().await;
    let work = async |cx: Cx<_>| {
        let one = async |tx: &mut _| {
            db.put(tx, 1).await?;
            line.end_after(0, End::Frozen);
            Ok(())
        };
        Ok(cx.step("one").tx(one).await?)
    };
    let job = Job::new("job", "1").stop_within(2 * SECOND);
    let job = job.stop_on(async { sleep(SECOND).await });
    let began = Instant::now();
    let error = job.run(&store, work).await.map(drop).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    let took = began.elapsed();
    assert!(took < 3 * SECOND + SECOND / 2, "{took:?}");
    assert!(db.rows().await.is_empty());
}

/// It has done nothing, so nobody looks for what has failed in it.
async fn r5_a_start_with_other_parameters_is_refused<D: Server>(db: &D) {
    let (store, _line) = db.process().await;
    let start = async |params: i32, fails: bool| {
        let work = async |cx: Cx<_>| {
            let one = async |_| match fails {
                true => Err("not today".into()),
                false => Ok(()),
            };
            Ok(cx.step("one").run(one).await?)
        };
        let job = Job::new("job", "1").params(&params);
        job.run(&store, work).await.map(drop)
    };
    start(1, true).await.expect_err("it fails");
    let error = start(2, false).await.expect_err("it has other parameters");
    assert_eq!(error.kind(), ErrorKind::Changed);
    let last = last_start(&store).await;
    assert_eq!(last.ending.as_deref(), Some("refused"));
    assert!(
        last.failure
            .expect("why")
            .contains("was begun with 1, not with 2")
    );
    start(1, false).await.expect("these are the first ones");
}
