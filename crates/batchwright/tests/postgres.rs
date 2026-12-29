//! The checks of `batchwright_testkit::conformance` on PostgreSQL, and what an error of it means.
//!
//! `BATCHWRIGHT_PG` is the address of a server on which the tests make databases of their own.

use batchwright::postgres::{Pg, PgTx, pool_options};
use batchwright::store::{Cause, Claim, CommitError, Fut, Save, StepId, Store, Take};
use batchwright::{Cx, Error, ErrorKind, Job, Result};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, Line, Remote, assert_causes, assert_seen_through, new_name, run, run_for, server,
};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use std::any::Any;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

/// A database of its own on the server.
struct Postgres {
    server: PgPool,
    name: String,
    options: PgConnectOptions,
    pool: PgPool,
}

async fn database() -> Option<Postgres> {
    let options: PgConnectOptions = server("BATCHWRIGHT_PG")?.parse().expect("not an address");
    let few = PgPoolOptions::new().max_connections(1);
    let server = few.connect_with(options.clone()).await.expect("no server");
    let name = new_name();
    let create = AssertSqlSafe(format!("create database {name}"));
    let created = sqlx::query(create).execute(&server).await;
    created.expect("no database");
    let options = options.database(&name);
    let pool = PgPool::connect_lazy_with(options.clone());
    let database = Postgres {
        server,
        name,
        options,
        pool,
    };
    database.prepare().await;
    Some(database)
}

impl Postgres {
    async fn prepare(&self) {
        let prepared = Pg::new(self.pool.clone()).prepare().await;
        prepared.expect("the tables cannot be made");
        self.run(
            "create table rows (id bigint primary key);
             create table late (id bigint unique deferrable initially deferred)",
        )
        .await;
    }

    async fn run(&self, sql: &'static str) {
        let done = sqlx::raw_sql(sql).execute(&self.pool).await;
        done.expect(sql);
    }

    /// The error of a statement that fails, on a connection that nobody uses after that.
    async fn error(&self, sql: &'static str) -> sqlx::Error {
        let mut connection = self.connect().await;
        let done = sqlx::raw_sql(sql).execute(&mut connection).await;
        done.expect_err(sql)
    }

    async fn connect(&self) -> PgConnection {
        // The pool tries again while the server has no connection to spare.
        let connection = self.pool.acquire().await;
        connection.expect("no connection").detach()
    }

    /// Connections that go over a line.
    fn line(&self, pool: PgPoolOptions) -> (PgPool, Line) {
        self.line_of(pool, "COMMIT")
    }

    /// The same, where requests with this word can be held up.
    fn line_of(&self, pool: PgPoolOptions, word: &'static str) -> (PgPool, Line) {
        let (host, port) = (self.options.get_host(), self.options.get_port());
        let line = Line::new(host, port, word);
        let options = self.options.clone().host("127.0.0.1").port(line.port);
        (pool.connect_lazy_with(options), line)
    }

    fn store(&self, pool: PgPoolOptions) -> Pg {
        Pg::new(pool.connect_lazy_with(self.options.clone()))
    }

    fn assert_causes(&self, expected: Cause, errors: Vec<(&str, sqlx::Error)>) {
        let store = Pg::new(self.pool.clone());
        assert_causes(&store, expected, errors, |e| {
            anyhow::Error::new(e).context("while saving").into()
        });
    }
}

impl Database for Postgres {
    type Store = Pg;

    async fn process(&self) -> Pg {
        Pg::new(PgPool::connect_lazy_with(self.options.clone()))
    }

    async fn put(&self, tx: &mut PgTx, row: i64) -> Result<()> {
        let insert = sqlx::query("insert into rows values ($1)").bind(row);
        insert.execute(&mut **tx).await?;
        Ok(())
    }

    async fn put_late(&self, tx: &mut PgTx) -> Result<bool> {
        let twice = "insert into late values (1), (1)";
        sqlx::query(twice).execute(&mut **tx).await?;
        Ok(true)
    }

    async fn end(&self, tx: &mut PgTx, commit: bool) {
        let end = if commit { "commit" } else { "rollback" };
        sqlx::query(end).execute(&mut **tx).await.expect(end);
    }

    async fn rows(&self) -> Vec<i64> {
        let rows = sqlx::query_scalar("select id from rows order by id");
        rows.fetch_all(&self.pool).await.expect("no rows")
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        let sql = format!("select row_to_json(t)::text from batchwright_{name} t");
        let rows = sqlx::query_scalar(AssertSqlSafe(sql));
        let rows: Vec<String> = rows.fetch_all(&self.pool).await.expect("no table");
        let rows = rows.iter().map(|row| serde_json::from_str(row));
        rows.collect::<Result<_, _>>().expect("no JSON")
    }

    async fn set_version(&self, version: Option<i32>) {
        let Some(version) = version else {
            return self.run("drop table batchwright_reject, batchwright_lease, batchwright_part, batchwright_step, batchwright_start, batchwright_run, batchwright_version").await;
        };
        let set = sqlx::query("update batchwright_version set version = $1").bind(version);
        set.execute(&self.pool).await.expect("no version");
    }

    async fn remove(self) {
        self.pool.close().await;
        let drop = AssertSqlSafe(format!("drop database {} with (force)", self.name));
        let dropped = sqlx::query(drop).execute(&self.server).await;
        dropped.expect("the database cannot be removed");
    }
}

impl Remote for Postgres {
    async fn remote(&self) -> (Pg, Line) {
        let pool = PgPoolOptions::new().acquire_timeout(Duration::from_secs(5));
        let (pool, line) = self.line(pool);
        (Pg::new(pool), line)
    }

    /// The functions of the job have both connections of the pool, and both that the engine may have next to that of the
    /// heartbeat.
    async fn busy(&self) -> (Pg, Box<dyn Any>) {
        let pool = PgPoolOptions::new().max_connections(2);
        let pool = pool.connect_lazy_with(self.options.clone());
        let used = [pool.acquire().await, pool.acquire().await];
        let used = used.map(|connection| connection.expect("no connection"));
        let store = Pg::new(pool);
        let parts = [begin(&store, MINUTE).await, begin(&store, MINUTE).await];
        (store, Box::new((used, parts)))
    }
}

conformance!(database);

type Errors = Vec<(&'static str, sqlx::Error)>;

async fn data_errors(db: &Postgres) -> Errors {
    db.run(
        "insert into rows values (1);
         create table strict (
             row bigint references rows, amount int check (amount > 0), name varchar(3) not null
         )",
    )
    .await;
    let zero = sqlx::query("insert into strict values (1, 1, $1)").bind("a\0");
    vec![
        (
            "a second row with the key",
            db.error("insert into rows values (1)").await,
        ),
        (
            "a row that comes twice in an upsert",
            db.error(
                "insert into rows values (3), (3) on conflict (id) do update set id = excluded.id",
            )
            .await,
        ),
        (
            "no such row to refer to",
            db.error("insert into strict values (2, 1, 'a')").await,
        ),
        (
            "a check",
            db.error("insert into strict values (1, 0, 'a')").await,
        ),
        (
            "null",
            db.error("insert into strict values (1, 1, null)").await,
        ),
        (
            "a text that is too long",
            db.error("insert into strict values (1, 1, 'abcd')").await,
        ),
        (
            "a text that is no number",
            db.error("insert into strict values (1, 'x', 'a')").await,
        ),
        (
            "a number out of range",
            db.error("insert into strict values (1, 3e9, 'a')").await,
        ),
        (
            "a day that is not there",
            db.error("select date '2026-02-30'").await,
        ),
        ("the character 0", zero.execute(&db.pool).await.unwrap_err()),
    ]
}

async fn passing_errors(db: &Postgres) -> Errors {
    db.run("insert into rows values (11), (12); insert into late values (1)")
        .await;
    let begin = async |sql: &'static str| {
        let mut connection = db.connect().await;
        let begun = sqlx::raw_sql(sql).execute(&mut connection).await;
        begun.expect(sql);
        connection
    };
    let mut one = begin("begin; select from rows where id = 11 for update").await;
    let mut two = begin("begin; select from rows where id = 12 for update").await;
    let impatient = "set lock_timeout = 1; select from rows where id = 11 for update";
    let lock = db.error(impatient).await;
    let (one, two) = tokio::join!(
        sqlx::raw_sql("select from rows where id = 12 for update").execute(&mut one),
        sqlx::raw_sql("select from rows where id = 11 for update").execute(&mut two),
    );
    let deadlock = one.and(two).unwrap_err();

    let mut old = begin("begin isolation level repeatable read; select from late").await;
    db.run("update late set id = 2").await;
    let met = sqlx::raw_sql("update late set id = 3")
        .execute(&mut old)
        .await;

    let mut idle = begin("set idle_in_transaction_session_timeout = 1; begin").await;
    sleep(Duration::from_millis(100)).await;
    let idle = sqlx::raw_sql("select 1").execute(&mut idle).await;

    let mut killed = begin("set application_name = 'killed'").await;
    db.run(
        "select pg_terminate_backend(pid) from pg_stat_activity
         where datname = current_database() and application_name = 'killed'",
    )
    .await;
    let killed = sqlx::raw_sql("select 1").execute(&mut killed).await;

    let (pool, line) = db.line(PgPoolOptions::new());
    let mut lost = pool.acquire().await.expect("no connection");
    line.cut();
    let lost = sqlx::raw_sql("select 1").execute(&mut *lost).await;

    let nobody = db.options.clone().port(1);
    let refused = PgConnection::connect_with(&nobody).await;
    let short = PgPoolOptions::new().acquire_timeout(Duration::from_millis(10));
    vec![
        ("a lock that takes too long", lock),
        ("a deadlock", deadlock),
        ("two transactions that met", met.unwrap_err()),
        (
            "a transaction that was idle for too long",
            idle.unwrap_err(),
        ),
        ("a connection that was killed", killed.unwrap_err()),
        ("a connection that broke", lost.unwrap_err()),
        ("no server", refused.unwrap_err()),
        (
            "no free connection",
            short.connect_with(nobody).await.unwrap_err(),
        ),
        (
            "a server that only reads",
            db.error("begin read only; insert into rows values (5)")
                .await,
        ),
    ]
}

const MINUTE: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(100);

/// A statement that fails as if another transaction had been in the way.
const BUSY: &str = "do $$ begin raise sqlstate '40001'; end $$";

/// How long a call may take that meets one silent connection, which has five seconds to answer.
const SOON: Duration = Duration::from_secs(9);

/// A transaction as the engine begins it for a function. Nobody looks at the part before the commit.
async fn begin(store: &Pg, lease: Duration) -> PgTx {
    let at = StepId {
        run: 1,
        step: "step".into(),
    };
    let claim = Claim {
        lease,
        ..Claim::new(at, 0, 1)
    };
    store.begin(&claim).await.expect("no transaction")
}

/// Takes the only part of a new step.
async fn own(store: &Pg) -> Claim {
    let opened = store.open("job", "1", &Value::Null, 1).await;
    let run = opened.expect("no run").run;
    let step = "step".into();
    let at = StepId { run, step };
    let split = store.split(&at, 1, &[Value::Null], None, &[]).await;
    split.expect("no part");
    let taken = store.take(&at, 1, 1, MINUTE, &[], &[]).await;
    match taken.expect("nothing was taken") {
        Take::Part(claim) => claim,
        other => panic!("the part is free, but `take` says {other:?}"),
    }
}

/// The process of the server that works for the transaction. There is one for each connection.
async fn process(tx: &mut PgTx) -> Result<i32> {
    let process = sqlx::query_scalar("select pg_backend_pid()");
    Ok(process.fetch_one(&mut **tx).await?)
}

/// The processes for so many transactions at the same time.
async fn processes(store: &Pg, transactions: usize) -> Vec<i32> {
    let (mut begun, mut processes) = (vec![], vec![]);
    for _ in 0..transactions {
        let mut tx = begin(store, MINUTE).await;
        processes.push(process(&mut tx).await.expect("no answer"));
        begun.push(tx);
    }
    for tx in begun {
        store.rollback(tx).await;
    }
    processes.sort_unstable();
    processes
}

/// A server has vanished, and another one is in its place. All connections of the engine are silent. The next
/// call finds that out with the first one, and does not try the others.
#[test]
fn r15_a_call_does_not_wait_long_for_connections_that_went_silent() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(PgPoolOptions::new().max_connections(4));
        let store = Pg::new(pool);
        processes(&store, 4).await;
        store.beat(1, &[]).await.expect("no heartbeat");
        line.silence();
        let (found, beat) = tokio::join!(
            timeout(SOON, store.unfinished(1, "", &[])),
            timeout(SOON, store.beat(1, &[])),
        );
        let found = found.expect("the call waits for a server that is not there");
        found.expect("no answer");
        let beat = beat.expect("the heartbeat waits for a server that is not there");
        beat.expect("no answer");
    });
}

/// The same, but the connection was in use at that moment. A call that is cut off after that does not keep its place,
/// and neither does a transaction that is dropped. There is only one place.
#[test]
fn r15_a_call_that_was_cut_off_does_not_keep_its_place() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(PgPoolOptions::new().max_connections(1));
        let store = Pg::new(pool);
        for undone in [true, false] {
            let tx = begin(&store, MINUTE).await;
            line.silence();
            if undone {
                let undone = timeout(SHORT, store.rollback(tx)).await;
                assert!(undone.is_err(), "the server is still there");
            } else {
                drop(tx);
            }
            let next = timeout(SOON, begin(&store, MINUTE)).await;
            let next = next.expect("its place is still taken");
            store.rollback(next).await;
        }
    });
}

/// With a short lease the engine does not let the first connection have its time to answer. The next call gets a new
/// one all the same, and does not try the other silent ones.
#[test]
fn r15_a_call_with_little_time_does_not_try_all_connections_that_went_silent() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(PgPoolOptions::new().max_connections(4));
        let store = Pg::new(pool);
        processes(&store, 4).await;
        line.silence();
        let first = timeout(SHORT, store.unfinished(1, "", &[])).await;
        assert!(first.is_err(), "the server is still there");
        let next = timeout(Duration::from_secs(4), store.unfinished(1, "", &[])).await;
        let next = next.expect("the call waits for a server that is not there");
        next.expect("no answer");
    });
}

/// The answer to the question whether a transaction is still there takes a minute. A heartbeat comes through all the
/// same, or parts with shorter leases would get lost.
#[test]
fn r15_a_question_about_a_transaction_does_not_hold_up_the_heartbeat() {
    run(database(), async |db: &Postgres| {
        db.run(
            "create schema other;
             create function other.pg_is_in_recovery() returns boolean language sql as 'select true from pg_sleep(60)'",
        )
        .await;
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set search_path to other, pg_catalog, public");
                set.execute(connection).await.map(drop)
            })
        });
        let store = db.store(options);
        // The first question comes after two seconds, and gets two seconds.
        let tx = begin(&store, Duration::from_secs(6)).await;
        let beat = async {
            sleep(Duration::from_millis(2500)).await;
            timeout(Duration::from_secs(1), store.beat(1, &[])).await
        };
        tokio::select! {
            why = store.gone(&tx) => panic!("nobody has said that: {why}"),
            beat = beat => {
                let beat = beat.expect("the heartbeat waits for the answer to the question");
                beat.expect("no answer");
            }
        }
    });
}

/// Somebody has locked everything and never lets it go. To the caller this is the same as a server that has vanished
/// after the first answer. Nobody else limits these calls.
#[test]
fn r15_a_call_from_outside_of_a_start_does_not_wait_without_an_end() {
    run_for(60 * MINUTE, database(), async |db: &Postgres| {
        let store = db.process().await;
        let opened = store.open("job", "1", &Value::Null, 1).await;
        opened.expect("no run");
        let mut other = db.connect().await;
        let lock = "begin; select pg_advisory_xact_lock(hashtext('batchwright')); select from batchwright_run for update";
        sqlx::raw_sql(lock).execute(&mut other).await.expect(lock);
        let calls: [Fut<'_, Result<(), Error>>; 4] = [
            Box::pin(store.prepare()),
            store.abandon("job", "1"),
            store.again("job", "1"),
            store.unblock("job", "1"),
        ];
        for mut call in calls {
            let since = Instant::now();
            let early = timeout(5 * SHORT, &mut call).await;
            assert!(early.is_err(), "it did not wait: {early:?}");
            // Nothing happens any more but that time goes by.
            tokio::time::pause();
            let end = timeout(3 * MINUTE, &mut call).await;
            let took = since.elapsed();
            tokio::time::resume();
            assert!(took < 2 * MINUTE + SHORT, "it took {took:?}");
            let error = end.expect("it still waits").expect_err("the row is locked");
            assert_eq!(error.kind(), ErrorKind::Database);
            let text = format!("{error:?}");
            assert!(text.contains("did not answer"), "{text}");
        }
        drop(other);
        store
            .abandon("job", "1")
            .await
            .expect("it can be made again");
    });
}

/// A server has vanished with a transaction. The function that works in it does not hear of that. The connection for
/// the questions was one to the old server, too, so there is no answer to the next one, which means nothing.
#[test]
fn r15_a_transaction_is_gone_when_its_server_has_vanished() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(PgPoolOptions::new());
        let store = Pg::new(pool);
        let tx = begin(&store, Duration::from_secs(6)).await;
        let mut gone = store.gone(&tx);
        // It asks every 2 seconds, and has the answer to the first question by then.
        let early = timeout(Duration::from_secs(3), &mut gone).await;
        assert!(early.is_err(), "the server has it: {early:?}");
        line.silence();
        let early = timeout(Duration::from_secs(4), &mut gone).await;
        assert!(early.is_err(), "the server still has it: {early:?}");
        db.run(
            "select pg_terminate_backend(pid) from pg_stat_activity
             where datname = current_database() and pid <> pg_backend_pid()",
        )
        .await;
        let why = timeout(Duration::from_secs(6), gone).await;
        let why = why.expect("nobody says that it is gone");
        assert!(why.to_string().contains("another server"), "{why}");
    });
}

/// Another server can have a process with the same number. And one that only reads knows nothing of the transactions
/// on the one that writes. The functions of the server that we ask are ours here, because their schema comes first.
#[test]
fn r15_a_transaction_is_gone_when_there_is_another_server() {
    run(database(), async |db: &Postgres| {
        db.run(
            "create schema other;
             create table other.server as select now() as began, true as reads;
             create function other.pg_postmaster_start_time() returns timestamptz language sql as 'select began from other.server';
             create function other.pg_is_in_recovery() returns boolean language sql as 'select reads from other.server'",
        )
        .await;
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set search_path to other, pg_catalog, public");
                set.execute(connection).await.map(drop)
            })
        });
        let store = db.store(options);
        let mut tx = begin(&store, Duration::from_secs(1)).await;
        let mut gone = store.gone(&tx);
        let mut is_gone = async || {
            for _ in 0..4 {
                if timeout(2 * SHORT, &mut gone).await.is_ok() {
                    return true;
                }
                // So that the server does not end it.
                process(&mut tx).await.expect("no answer");
            }
            false
        };
        db.run("update other.server set reads = false").await;
        assert!(!is_gone().await, "it is the same server");
        db.run("update other.server set began = began + interval '1 second', reads = true")
            .await;
        assert!(!is_gone().await, "a server that only reads has said it");
        db.run("update other.server set reads = false").await;
        assert!(is_gone().await, "it is another server");
    });
}

/// The server has ended it, because it has heard nothing of the function for longer than the lease.
#[test]
fn r15_a_transaction_is_gone_when_its_function_waits_too_long() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let lease = Duration::from_secs(1);
        let tx = begin(&store, lease).await;
        let why = timeout(3 * lease, store.gone(&tx)).await;
        let why = why.expect("nobody says that it is gone");
        assert!(why.to_string().contains("the `lease`"), "{why}");
    });
}

/// The job has used up the pool, and the engine does all its work all the same.
#[test]
fn r11_the_engine_needs_no_connection_of_the_job() {
    run(database(), async |db: &Postgres| {
        let one = PgPoolOptions::new().max_connections(1);
        let pool = one.connect_lazy_with(db.options.clone());
        let used = pool.acquire().await.expect("no connection");
        let work = async |cx: Cx<PgTx>| {
            let step = cx.step("step");
            step.tx(async |tx| db.put(tx, 1).await).await?;
            Ok(())
        };
        let store = Pg::new(pool);
        let done = Job::new("job", 1).patience(SHORT).run(&store, work).await;
        let _ = done.expect("the engine waits for the job");
        drop(used);
        assert_eq!(db.rows().await, [1]);
    });
}

/// The connections are used again after each end of a transaction, and there are never more of them than the pool
/// may have.
#[test]
fn r11_the_engine_has_no_more_connections_than_the_pool_may_have() {
    run(database(), async |db: &Postgres| {
        let two = PgPoolOptions::new().max_connections(2);
        // Time enough to open one on a machine that is busy.
        let store = db.store(two.acquire_timeout(20 * SHORT));
        let before = processes(&store, 2).await;
        let used = (begin(&store, MINUTE).await, begin(&store, MINUTE).await);
        let third = store.unfinished(1, "", &[]).await;
        let error = third.expect_err("there is a third one");
        assert_eq!(store.cause(&*error), Cause::Passing, "{error}");
        store.rollback(used.0).await;
        store.rollback(used.1).await;
        assert_eq!(processes(&store, 2).await, before);

        let work = async |cx: Cx<PgTx>| {
            let mut processes = vec![];
            for n in 0..4 {
                let step = cx.step(format!("step {n}"));
                processes.push(step.tx(process).await?);
            }
            Ok(processes)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let done = done.expect("the job failed").value;
        assert!(
            done.iter().all(|process| before.contains(process)),
            "{done:?} are not all in {before:?}"
        );
    });
}

/// As the pool would do it.
#[test]
fn connections_that_are_too_old_are_replaced() {
    run(database(), async |db: &Postgres| {
        let idle = PgPoolOptions::new().idle_timeout(SHORT);
        let old = PgPoolOptions::new().max_lifetime(SHORT);
        for options in [idle, old] {
            let store = db.store(options);
            let before = processes(&store, 1).await;
            sleep(2 * SHORT).await;
            assert_ne!(processes(&store, 1).await, before);
        }
    });
}

/// It can say where the tables are, for example.
#[test]
fn what_the_pool_does_with_a_new_connection_is_done_for_the_engine() {
    run(database(), async |db: &Postgres| {
        db.run("create schema other; create table other.mine (id bigint)")
            .await;
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set search_path to other");
                set.execute(connection).await.map(drop)
            })
        });
        let store = db.store(options);
        store.prepare().await.expect("the tables cannot be made");
        let work = async |cx: Cx<PgTx>| {
            let insert = async |tx: &mut PgTx| {
                sqlx::raw_sql("insert into mine values (1)")
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            Ok(cx.step("step").tx(insert).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let _ = done.expect("the job does not find its table");
        assert_eq!(db.table("run").await.len(), 0, "it was the other one");
    });
}

/// After a statement that has failed, PostgreSQL does not answer any question in the transaction, not even whether it is
/// the one that was begun. All of them use the same connection, one after the other.
#[test]
fn r20_check_notices_a_transaction_that_the_function_has_begun_itself() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(1));
        store.prepare().await.expect("the tables cannot be made");
        let claim = own(&store).await;
        let mut row = 0;
        for (does, ended) in [
            ("select", false),
            ("commit", true),
            ("commit; begin", true),
            ("rollback; begin", true),
            ("select", false),
        ] {
            for fails in [false, true] {
                let mut tx = store.begin(&claim).await.expect("no transaction");
                row += 1;
                let insert = sqlx::query("insert into rows values ($1)").bind(row);
                insert.execute(&mut *tx).await.expect("no row");
                sqlx::raw_sql(does).execute(&mut *tx).await.expect(does);
                if fails {
                    let failed = sqlx::raw_sql(BUSY).execute(&mut *tx).await;
                    failed.expect_err("a statement that fails");
                }
                let checked = store.check(&mut tx, &claim).await;
                store.rollback(tx).await;
                let text = format!("`{does}`, fails: {fails}: {checked:?}");
                match checked {
                    // Nothing of it is there, so it does no harm to do it again.
                    Err(CommitError::Refused(_)) if does == "rollback; begin" => {
                        assert!(fails, "{text}")
                    }
                    Err(CommitError::Ended) => assert!(ended, "{text}"),
                    Err(CommitError::Refused(_)) => assert!(!ended && fails, "{text}"),
                    Ok(()) => assert!(!ended && !fails, "{text}"),
                    _ => panic!("{text}"),
                }
            }
        }
        assert_eq!(db.rows().await, [3, 4, 5, 6]);
    });
}

/// Somebody else has locked the tables of the engine, and a statement does not wait for them. What the session knows by
/// itself it says all the same.
#[test]
fn r20_a_transaction_that_the_user_ended_is_noticed_without_a_table() {
    run(database(), async |db: &Postgres| {
        // A role or a database can have such a limit as well.
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set lock_timeout = 20");
                set.execute(connection).await.map(drop)
            })
        });
        let store = db.store(options);
        let claim = own(&store).await;
        let mut other = db.connect().await;
        let lock = "begin; lock table batchwright_lease, batchwright_part in access exclusive mode";
        sqlx::raw_sql(lock).execute(&mut other).await.expect(lock);
        for (does, ended) in [
            ("select", false),
            ("commit", true),
            ("rollback", true),
            ("commit; begin", true),
        ] {
            for (fails, saves) in [(false, false), (false, true), (true, false), (true, true)] {
                let mut tx = store.begin(&claim).await.expect("no transaction");
                sqlx::raw_sql(does).execute(&mut *tx).await.expect(does);
                if fails {
                    let failed = sqlx::raw_sql(BUSY).execute(&mut *tx).await;
                    failed.expect_err("a statement that fails");
                }
                let answer = match saves {
                    true => {
                        let save = Save {
                            seq: 1,
                            ..Save::default()
                        };
                        store.commit(tx, &claim, &save).await
                    }
                    false => {
                        let checked = store.check(&mut tx, &claim).await;
                        store.rollback(tx).await;
                        checked
                    }
                };
                let text = format!("`{does}`, fails: {fails}, saves: {saves}: {answer:?}");
                let answer = answer.expect_err(&text);
                assert_eq!(matches!(answer, CommitError::Ended), ended, "{text}");
            }
        }
    });
}

/// The step could be cut off while the store waits for something else, and then nobody would hear what the function has
/// done.
#[test]
fn r20_the_answer_that_a_transaction_has_ended_comes_at_once() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line_of(PgPoolOptions::new(), "ROLLBACK");
        let store = Pg::new(pool);
        let claim = own(&store).await;
        for fails in [false, true] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            let ended = sqlx::raw_sql("commit").execute(&mut *tx).await;
            ended.expect("the function cannot commit");
            if fails {
                let begun = sqlx::raw_sql("begin").execute(&mut *tx).await;
                begun.expect("the function cannot begin");
                let failed = sqlx::raw_sql(BUSY).execute(&mut *tx).await;
                failed.expect_err("a statement that fails");
            }
            line.hold();
            let save = Save {
                seq: 1,
                ..Save::default()
            };
            let answer = timeout(20 * SHORT, store.commit(tx, &claim, &save)).await;
            line.go();
            assert!(matches!(answer, Ok(Err(CommitError::Ended))), "{answer:?}");
        }
    });
}

/// The error of its last statement says that the same can work the next time. But what it has committed itself would
/// be there twice.
#[test]
fn r20_a_function_that_commits_and_then_fails_in_a_transaction_of_its_own_is_not_called_again() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new());
        let calls = AtomicI64::new(0);
        let work = async |cx: Cx<PgTx>| {
            let work = async |tx: &mut PgTx| {
                let call = calls.fetch_add(1, Relaxed);
                let insert = sqlx::query("insert into rows values ($1)").bind(call);
                insert.execute(&mut **tx).await?;
                sqlx::raw_sql("commit; begin").execute(&mut **tx).await?;
                sqlx::raw_sql(BUSY).execute(&mut **tx).await?;
                Ok(())
            };
            Ok(cx.step("step").tx(work).await?)
        };
        let ended = Job::new("job", 1).run(&store, work).await;
        let error = ended.expect_err("the function has ended the transaction");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert_eq!(db.rows().await, [0]);
    });
}

/// It does not even say that something has failed. Then the engine is the first to hear of it, when it saves.
#[test]
fn r20_a_function_that_commits_and_hides_an_error_in_a_transaction_of_its_own_is_refused() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let work = async |tx: &mut PgTx| {
                sqlx::raw_sql("commit; begin").execute(&mut **tx).await?;
                let _ = sqlx::raw_sql(BUSY).execute(&mut **tx).await;
                Ok(())
            };
            Ok(cx.step("step").tx(work).await?)
        };
        let ended = Job::new("job", 1).run(&store, work).await;
        let error = ended.expect_err("the function has ended the transaction");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    });
}

/// This has to come before anything is read in the transaction, and outside of a savepoint.
#[test]
fn r20_a_function_can_choose_the_isolation_level() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let work = async |tx: &mut PgTx| {
                let choose = "set transaction isolation level serializable";
                sqlx::raw_sql(choose).execute(&mut **tx).await?;
                let level = sqlx::query_scalar("select current_setting('transaction_isolation')");
                Ok(level.fetch_one(&mut **tx).await?)
            };
            Ok(cx.step("step").tx(work).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let level: String = done.expect("the job failed").value;
        assert_eq!(level, "serializable");
    });
}

/// sqlx makes a savepoint of a transaction that a function begins in the one it was given.
#[test]
fn r20_a_function_can_begin_a_transaction_inside_of_its_own() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(1));
        let insert = async |tx: &mut PgConnection, row: i64| {
            let insert = sqlx::query("insert into rows values ($1)").bind(row);
            insert.execute(tx).await.map(drop)
        };
        let work = async |cx: Cx<PgTx>| {
            // Every step has the same connection.
            for n in 1..=3 {
                let work = async |tx: &mut PgTx| {
                    let mut inner = tx.begin().await?;
                    insert(&mut inner, 10 * n).await?;
                    inner.rollback().await?;
                    let mut inner = tx.begin().await?;
                    insert(&mut inner, n).await?;
                    Ok(inner.commit().await?)
                };
                cx.step(format!("step {n}")).tx(work).await?;
            }
            Ok(())
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let _ = done.expect("the job failed");
        assert_eq!(db.rows().await, [1, 2, 3]);
    });
}

/// Our options for a pool: a connection that has gone silent in the pool is not handed out.
#[test]
fn r15_the_pool_does_not_wait_long_for_a_connection_that_went_silent() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(pool_options().max_connections(1));
        drop(pool.acquire().await.expect("no connection"));
        while pool.num_idle() == 0 {
            sleep(SHORT / 20).await;
        }
        line.silence();
        let next = timeout(SOON, pool.acquire()).await;
        let next = next.expect("the pool waits for a server that is not there");
        next.expect("no connection");
    });
}

/// The same for one that was in use when its server vanished. Its place in the pool is free soon after it comes back.
#[test]
fn r15_a_connection_that_went_silent_does_not_keep_its_place() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.line(pool_options().max_connections(1));
        let used = pool.acquire().await.expect("no connection");
        line.silence();
        drop(used);
        let next = timeout(SOON, pool.acquire()).await;
        let next = next.expect("its place is still taken");
        next.expect("no connection");
    });
}

/// What PostgreSQL says about a row is held against the item.
#[test]
fn r21_errors_about_a_row_blame_the_data() {
    run(database(), async |db: &Postgres| {
        db.assert_causes(Cause::Data, data_errors(db).await);
    });
}

/// What can work the next time is tried again.
#[test]
fn r19_passing_errors_are_known() {
    run(database(), async |db: &Postgres| {
        db.assert_causes(Cause::Passing, passing_errors(db).await);
    });
}

/// Mistakes of the program are neither tried again nor held against an item.
#[test]
fn r21_errors_of_the_program_blame_nobody() {
    run(database(), async |db: &Postgres| {
        let errors = vec![
            (
                "no such table",
                db.error("insert into nothing values (1)").await,
            ),
            (
                "no such column",
                db.error("insert into rows (nothing) values (1)").await,
            ),
            ("no SQL", db.error("insert into").await),
            ("no such row", sqlx::Error::RowNotFound),
        ];
        db.assert_causes(Cause::Other, errors);
    });
}

/// An error of a job can show that of sqlx as if it were its own. Then there is nothing to be found
/// of sqlx, but what the server said is still there.
#[test]
fn r19_a_transparent_error_does_not_hide_what_the_server_said() {
    run(database(), async |db: &Postgres| {
        let mut errors = data_errors(db).await;
        errors.extend(passing_errors(db).await);
        errors.retain(|(_, error)| error.as_database_error().is_some());
        assert!(errors.len() > 10);
        assert_seen_through(&Pg::new(db.pool.clone()), errors);
    });
}

/// Processes that start for the first time can all make the tables, and later ones leave them.
#[test]
fn r6_tables_are_made_once() {
    run(database(), async |db: &Postgres| {
        db.set_version(None).await;
        let (one, two, three) = (db.process().await, db.process().await, db.process().await);
        let prepared = tokio::try_join!(one.prepare(), two.prepare(), three.prepare());
        prepared.expect("several processes cannot make the tables at the same time");
        assert_eq!(db.table("version").await.len(), 1);

        one.open("job", "key", &Value::Null, 1)
            .await
            .expect("no run");
        one.prepare().await.expect("the tables are there");
        assert_eq!(
            db.table("run").await.len(),
            1,
            "`prepare` has removed a run"
        );

        db.set_version(Some(2)).await;
        let newer = one.prepare().await.expect_err("tables that are newer");
        assert_eq!(newer.kind(), ErrorKind::Tables, "{newer}");
    });
}
