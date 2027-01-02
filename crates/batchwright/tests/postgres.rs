//! The checks of `batchwright_testkit::conformance` on PostgreSQL, and what an error of it means.
//!
//! `BATCHWRIGHT_PG` is the address of a server on which the tests make databases of their own.

#[path = "run-0.1.0/mod.rs"]
mod half;

use batchwright::operate::operate_into;
use batchwright::postgres::{self, Pg, PgTx, pool_options};
use batchwright::store::{
    Cause, Claim, CommitError, Counts, Ending, Fut, Reject, RunQuery, RunState, Save, StepId,
    Store, Take, Work,
};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Result, Times, bad, fatal, pages};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, Line, Remote, assert_causes, assert_seen_through, new_name, run, run_for, server,
    undone,
};
use batchwright_testkit::random::{self, Setting};
use batchwright_testkit::records::records;
use futures_util::future::join;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use std::any::Any;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::future::ready;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::Notify;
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
             create table late (id bigint unique deferrable initially deferred);
             create table links (id bigint references rows)",
        )
        .await;
    }

    /// The rows of one of our tables, as `docs/tables.md` has them.
    async fn rows_like(&self, name: &str, like: &str) -> Vec<Value> {
        let sql = format!("select row_to_json(t)::text from batchwright_{name} t {like}");
        let rows = sqlx::query_scalar(AssertSqlSafe(sql));
        let rows: Vec<String> = rows.fetch_all(&self.pool).await.expect("no table");
        let rows = rows.iter().map(|row| serde_json::from_str(row));
        rows.collect::<Result<_, _>>().expect("no JSON")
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

    /// The processes of the server that wait for a lock in this database.
    async fn waiting(&self) -> Vec<i32> {
        let sql = "select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'";
        let waiting = sqlx::query_scalar(sql).fetch_all(&self.pool);
        waiting.await.expect(sql)
    }

    /// Waits until there is another one than these.
    async fn another_waits(&self, before: &[i32]) {
        while self.waiting().await.iter().all(|pid| before.contains(pid)) {
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// Lets somebody in who owns nothing and may do only this. `{role}` stands for the name.
    async fn role(&self, rights: &str) -> PgConnectOptions {
        let role = format!("create role {{role}} login password 'batch'; {rights}");
        let role = AssertSqlSafe(role.replace("{role}", &self.name));
        let made = sqlx::raw_sql(role).execute(&self.pool).await;
        made.expect("the role cannot be made");
        let options = self.options.clone();
        options.username(&self.name).password("batch")
    }

    /// How many rows of our two largest tables the server has read so far, once at least so many leases were changed.
    async fn rows_read(&self, changed: i64) -> i64 {
        let sql = "select (sum(seq_tup_read + idx_tup_fetch))::bigint, (max(n_tup_upd) filter (where relname like '%lease'))::bigint
            from pg_stat_user_tables where relname in ('batchwright_part', 'batchwright_lease')";
        loop {
            let (read, now): (i64, i64) = sqlx::query_as(sql)
                .fetch_one(&self.pool)
                .await
                .expect("no statistics");
            if now >= changed {
                return read;
            }
            // A connection tells of it when it has nothing to do or is closed.
            sleep(SHORT).await;
        }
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

    async fn put_behind(&self, tx: &mut PgTx, row: i64, other: i64) -> Result<bool> {
        let link = sqlx::query("insert into links values ($1)").bind(other);
        link.execute(&mut **tx).await?;
        self.put(tx, row).await?;
        Ok(true)
    }

    async fn isolate(&self, tx: &mut PgTx) -> Result<()> {
        let level = "set transaction isolation level repeatable read";
        sqlx::query(level).execute(&mut **tx).await?;
        Ok(())
    }

    async fn each<T>(
        &self,
        tx: &mut PgTx,
        items: &[T],
        write: impl AsyncFn(&mut PgTx, &T) -> Result<()>,
    ) -> Result<Vec<Result<()>>> {
        postgres::each(tx, items, write).await
    }

    async fn end(&self, tx: &mut PgTx, commit: bool) {
        let end = if commit { "commit" } else { "rollback" };
        sqlx::query(end).execute(&mut **tx).await.expect(end);
    }

    async fn rows(&self) -> Vec<i64> {
        let rows = sqlx::query_scalar("select id from rows order by id");
        rows.fetch_all(&self.pool).await.expect("no rows")
    }

    async fn rows_between(&self, first: i64, last: i64) -> Vec<i64> {
        let rows = "select id from rows where id >= $1 and id < $2 order by id";
        let rows = sqlx::query_scalar(rows).bind(first).bind(last);
        rows.fetch_all(&self.pool).await.expect("no rows")
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        self.rows_like(name, "").await
    }

    async fn table_of(&self, name: &str, run: i64) -> Vec<Value> {
        self.rows_like(name, &format!("where run = {run}")).await
    }

    async fn set_version(&self, version: Option<i32>) {
        let Some(version) = version else {
            return self.run("drop table if exists batchwright_work, batchwright_reject, batchwright_lease, batchwright_part, batchwright_step, batchwright_start, batchwright_run, batchwright_version").await;
        };
        let set = sqlx::query("update batchwright_version set version = $1").bind(version);
        set.execute(&self.pool).await.expect("no version");
    }

    async fn set_additions(&self, additions: i32) {
        let set = sqlx::query("update batchwright_version set additions = $1").bind(additions);
        set.execute(&self.pool).await.expect("no such column");
    }

    async fn make_older(&self) {
        self.set_version(None).await;
        self.run(include_str!("tables-2.sql")).await;
    }

    async fn set_state(&self, run: i64, state: &'static str) {
        self.run(
            "alter table batchwright_run drop constraint if exists batchwright_run_state_check",
        )
        .await;
        let set = sqlx::query("update batchwright_run set state = $1 where run = $2");
        let set = set.bind(state).bind(run).execute(&self.pool).await;
        set.expect("no run");
    }

    async fn forget_totals(&self, run: i64) {
        let forget = "update batchwright_run set read = null, written = null, rejected = null, in_doubt = null, left_out = null
            where run = $1";
        let forget = sqlx::query(forget).bind(run).execute(&self.pool).await;
        forget.expect("no run");
    }

    async fn remove(self) {
        self.pool.close().await;
        for drop in ["database", "role if exists"] {
            let force = if drop == "database" {
                "with (force)"
            } else {
                ""
            };
            let drop = AssertSqlSafe(format!("drop {drop} {} {force}", self.name));
            let dropped = sqlx::query(drop).execute(&self.server).await;
            dropped.expect("the database or its role cannot be removed");
        }
    }
}

impl Remote for Postgres {
    async fn remote(&self) -> (Pg, Line) {
        let pool = PgPoolOptions::new().acquire_timeout(Duration::from_secs(5));
        let (pool, line) = self.line(pool);
        (Pg::new(pool), line)
    }

    /// The functions of the job have both connections of the pool, and all four that the engine may have next to that of
    /// the heartbeat.
    async fn busy(&self) -> (Pg, Box<dyn Any>) {
        let pool = PgPoolOptions::new().max_connections(2);
        let pool = pool.connect_lazy_with(self.options.clone());
        let used = [pool.acquire().await, pool.acquire().await];
        let used = used.map(|connection| connection.expect("no connection"));
        let store = Pg::new(pool);
        let mut parts = vec![];
        for _ in 0..4 {
            parts.push(begin(&store, MINUTE).await);
        }
        (store, Box::new((used, parts)))
    }
}

conformance!(database);

/// A few random jobs that are always the same ones. See `batchwright_testkit::random` for how to run more of them.
#[tokio::test]
async fn r16_random_jobs_write_every_item_once() {
    let database = async |_| database().await;
    random::write::write(random::seeds(12), &Setting::in_real_time(), database).await;
}

/// The same for jobs that send, with a receiver that remembers what it got.
#[tokio::test]
async fn r22_random_jobs_send_every_item_as_they_say() {
    let database = async |_| database().await;
    random::send::send(random::seeds(12), &Setting::in_real_time(), database).await;
}

/// The same for both, with several processes for each, of which some vanish.
#[test]
fn r11_random_jobs_are_done_by_several_processes() {
    random::many::many(random::seeds(8), 8, database);
}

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
    let opened = store.open("job", "1", &Value::Null, 1, MINUTE, false).await;
    let run = opened.expect("no run").run;
    let step = "step".into();
    let at = StepId { run, step };
    let split = store.split(&at, 1, &[Value::Null], None, &[], &[]).await;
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
        store.beat(1, MINUTE, &[]).await.expect("no heartbeat");
        line.silence();
        let (found, beat) = tokio::join!(
            timeout(SOON, store.unfinished(1, "", &[])),
            timeout(SOON, store.beat(1, MINUTE, &[])),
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
            timeout(Duration::from_secs(1), store.beat(1, MINUTE, &[])).await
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
        let opened = store.open("job", "1", &Value::Null, 1, MINUTE, false).await;
        opened.expect("no run");
        let mut other = db.connect().await;
        let lock = "begin; select from batchwright_run for update";
        sqlx::raw_sql(lock).execute(&mut other).await.expect(lock);
        let calls: [Fut<'_, Result<(), Error>>; 3] = [
            store.abandon("job", "1"),
            store.again("job", "1"),
            store.unblock("job", "1"),
        ];
        for mut call in calls {
            // The server can still be at work on the last one.
            let before = db.waiting().await;
            let since = Instant::now();
            tokio::select! {
                early = &mut call => panic!("it did not wait: {early:?}"),
                () = db.another_waits(&before) => {}
            }
            // Nothing happens any more but that time goes by.
            tokio::time::pause();
            let end = timeout(3 * MINUTE, &mut call).await;
            let took = since.elapsed();
            tokio::time::resume();
            assert!(took < 2 * MINUTE + SHORT, "it took {took:?}");
            let error = end.expect("it still waits").expect_err("the row is locked");
            assert_eq!(error.kind(), ErrorKind::Unavailable);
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

/// No server is needed to see that, and nobody gets further by starting again later. If nobody is there, that can help.
#[tokio::test]
async fn r31_an_address_that_is_none_is_refused() {
    for address in ["localhost/shop", "postgres://localhost/shop?sslmode=no"] {
        let refused = Pg::connect(address).await;
        let refused = refused.expect_err("nobody said a word");
        assert_eq!(
            (refused.kind(), &*refused.to_string()),
            (
                ErrorKind::Misuse,
                "the address of the database cannot be read"
            )
        );
        assert!(format!("{refused:?}").contains(": error with configuration: "));
    }
    let nobody = Pg::connect("postgres://127.0.0.1:1/shop").await;
    let nobody = nobody.expect_err("nobody is there");
    assert_eq!(nobody.kind(), ErrorKind::Unavailable, "{nobody:?}");
}

/// The page that says what rights a role needs.
const TABLES: &str = include_str!("../../../docs/tables.md");

/// The rights with each table that each call needs: pairs of a right and a table.
fn rights_of_calls() -> Vec<(String, Vec<(&'static str, &'static str)>)> {
    let cells = |line: &'static str| line.trim_matches('|').split('|').map(str::trim);
    let mut table = TABLES
        .lines()
        .skip_while(|line| !line.starts_with("| Call | version |"));
    let names: Vec<_> = cells(table.next().expect("no table")).skip(1).collect();
    let rows = table.skip(1).take_while(|line| line.starts_with('|'));
    let rows = rows.flat_map(|row| {
        let mut cells = cells(row);
        let calls = cells.next().expect("no call").split(", ");
        let cells = names.iter().zip(cells);
        let rights = cells.flat_map(|(table, rights)| {
            let rights = rights.split_whitespace().map(|right| match right {
                "S" => "select",
                "I" => "insert",
                "U" => "update",
                "D" => "delete",
                other => panic!("there is no right {other}"),
            });
            rights.map(move |right| (right, *table))
        });
        let rights: Vec<_> = rights.collect();
        calls.map(move |call| (call.trim_matches('`').to_owned(), rights.clone()))
    });
    rows.collect()
}

/// For starts and owners, of which no two have the same one.
static NUMBERS: AtomicI64 = AtomicI64::new(1_000_000);

/// Everything that a start can do with our tables, one after the other: a step that had another name before, in which an item is set aside,
/// and one that may have sent something and has no result.
async fn whole_start(store: &Pg, key: &str) -> Result<()> {
    let text = |error: CommitError| format!("{error:?}");
    let (start, params) = (NUMBERS.fetch_add(1, Relaxed), json!(1));
    let opened = store.open("job", key, &params, start, MINUTE, true);
    let run = opened.await?.run;
    store.unfinished(run, "", &[]).await?;
    store.begun(run, "load[0] > ").await?;
    for (step, formerly) in [("load", vec!["read".to_owned()]), ("send", vec![])] {
        let at = StepId {
            run,
            step: step.into(),
        };
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let inputs = [Value::Null];
        let split = store.split(&at, start, &inputs, None, &[], &formerly);
        split.await?;
        let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await?;
        let Take::Part(claim) = taken else {
            return Err(format!("nothing was taken: {taken:?}").into());
        };
        store.beat(start, MINUTE, &[(owner, MINUTE)]).await?;
        let is_load = step == "load";
        let aside = Reject {
            position: json!(7),
            kind: "work",
            reason: "it is broken".into(),
            item: None,
        };
        let save = Save {
            seq: 1,
            sending: (!is_load).then(|| json!({ "maybe": [1, 2] })),
            rejects: Vec::from_iter(is_load.then_some(aside)),
            done: is_load,
            ..Save::default()
        };
        let mut tx = store.begin(&claim).await?;
        store.check(&mut tx, &claim).await.map_err(text)?;
        store.rollback(tx).await;
        let tx = store.begin(&claim).await?;
        store.commit(tx, &claim, &save).await.map_err(text)?;
        store.settle(&claim, 1).await?;
        store.release(owner).await?;
        if !is_load {
            store.fail(&at, start, "it has failed", &[]).await?;
        }
        store.rejected(&at).await?;
        store.done(&at).await?;
        store.note(run, start, &[work(step)]).await?;
    }
    let ending = Ending::Completed(Value::Null);
    let left = undone(store.finish(run, start, &ending, &[]).await?);
    assert_eq!(left, [""; 0]);
    Ok(())
}

/// A run with rows in each table, with a step `left` that is not done.
async fn run_for_calls(store: &Pg, key: &str) -> Result<i64> {
    whole_start(store, key).await?;
    store.again("job", key).await?;
    let (at, start) = start_with(store, key, "left", 2).await;
    let owner = NUMBERS.fetch_add(1, Relaxed);
    let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await?;
    let Take::Part(claim) = taken else {
        return Err(format!("nothing was taken: {taken:?}").into());
    };
    let save = Save {
        seq: 1,
        sending: Some(json!({ "maybe": [1] })),
        ..Save::default()
    };
    let saved = store
        .commit(store.begin(&claim).await?, &claim, &save)
        .await;
    saved.map_err(|error| format!("{error:?}"))?;
    store.release(owner).await?;
    store.note(at.run, start, &[work("left")]).await?;
    Ok(at.run)
}

/// Makes a call that is in the documentation.
async fn make_call(store: &Pg, call: &str, key: &str, run: i64) -> Result<()> {
    let new = RunQuery::new;
    match call {
        "a start" => whole_start(store, key).await?,
        "find(..)" => drop(store.find("job", key).await?),
        "runs(..)" => {
            drop(store.runs(&new().job("job").key(key)).await?);
            drop(store.runs(&new().open().idle(SHORT)).await?);
            drop(store.runs(&new().unclean().ended_before(SHORT)).await?);
        }
        "starts(..)" => drop(store.starts(run, 10).await?),
        "steps(..)" => drop(store.steps(run).await?),
        "rejects(..)" => drop(store.rejects(run, 0, 10).await?),
        "stop(..)" => drop(store.stop("job", key).await?),
        "unblock(..)" => store.unblock("job", key).await?,
        "drop_step(..)" => store.drop_step("job", key, "left").await?,
        "abandon(..)" => store.abandon("job", key).await?,
        "again(..)" => store.again("job", key).await?,
        "delete(..)" => drop(store.delete(Duration::ZERO).await?),
        _ => panic!("nobody knows how to call {call}"),
    }
    Ok(())
}

/// Each call works for a role that has exactly the rights in the documentation, and for none that misses one of them.
#[test]
fn each_call_needs_the_rights_in_the_documentation() {
    run(database(), async |db: &Postgres| {
        let owner = db.process().await;
        let role = db.role("grant usage on schema public to {role}").await;
        let change = async |verb: &str, rights: &[(&str, &str)], to: &str| {
            let sql = rights.iter().map(|(right, table)| {
                let name = &db.name;
                format!("{verb} {right} on batchwright_{table} {to} {name};")
            });
            let sql = AssertSqlSafe(sql.collect::<String>());
            let done = sqlx::raw_sql(sql).execute(&db.pool).await;
            done.expect("no such right");
        };
        for (call, rights) in rights_of_calls() {
            let run = run_for_calls(&owner, &call).await.expect(&call);
            if ["a start", "again(..)", "delete(..)"].contains(&&*call) {
                owner.abandon("job", &call).await.expect(&call);
            }
            if call == "a start" {
                owner.again("job", &call).await.expect(&call);
            }
            let one = PgPoolOptions::new().max_connections(1);
            let store = Pg::new(one.connect_lazy_with(role.clone()));
            change("grant", &rights, "to").await;
            for (number, right) in rights.iter().enumerate() {
                change("revoke", &[*right], "from").await;
                let key = match &*call {
                    "a start" => format!("{number}"),
                    _ => call.clone(),
                };
                let without = make_call(&store, &call, &key, run).await;
                let Err(error) = without else {
                    panic!("{call} does not need {right:?}");
                };
                let error = format!("{error:?}");
                assert!(error.contains("permission denied"), "{call}: {error}");
                change("grant", &[*right], "to").await;
            }
            let all = make_call(&store, &call, &call, run).await;
            all.unwrap_or_else(|e| panic!("{call} needs more: {e:?}"));
            change("revoke", &rights, "from").await;
        }
    });
}

/// Whoever copies a query out of the documentation gets an answer.
#[test]
fn the_queries_in_the_documentation_work() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        run_for_calls(&store, "2026-12-27").await.expect("no run");
        let (page, _) = TABLES
            .split_once("## In MySQL and MariaDB")
            .expect("these have queries of their own");
        let blocks = page.split("```sql").skip(1);
        let blocks = blocks.map(|block| block.split("```").next().unwrap_or(block).trim());
        let queries: Vec<_> = blocks
            .filter(|sql| !sql.starts_with("create role"))
            .collect();
        for &sql in &queries {
            let answer = sqlx::raw_sql(sql).fetch_all(&db.pool).await;
            answer.unwrap_or_else(|e| panic!("{e}:\n{sql}"));
        }
        assert!(queries.len() > 5, "only {}", queries.len());
    });
}

/// The statements in the documentation make a role that can do everything but change the tables: all the calls, and a job with items that are
/// set aside, a step that has failed and a heartbeat.
#[test]
fn the_role_in_the_documentation_has_enough_rights() {
    run(database(), async |db: &Postgres| {
        let (_, rights) = TABLES
            .split_once("create role shop_batch login;")
            .expect("no role");
        let (rights, _) = rights.split_once("```").expect("no end");
        let role = db.role(&rights.replace("shop_batch", "{role}")).await;
        db.run("grant insert on rows to public").await;
        let store = Pg::new(pool_options().connect_lazy_with(role));
        store.prepare().await.expect("nothing is missing");
        for (call, _) in rights_of_calls() {
            let run = run_for_calls(&store, &call).await.expect(&call);
            if ["again(..)", "delete(..)"].contains(&&*call) {
                store.abandon("job", &call).await.expect(&call);
            }
            let key = format!("for {call}");
            let key = if call == "a start" { &key } else { &call };
            make_call(&store, &call, key, run).await.expect(&call);
        }

        let job = Job::new("job", "1").alone().lease(Duration::from_secs(1));
        let work = async |cx: Cx<PgTx>| {
            let parts = cx.step("files").formerly("old");
            let parts = parts.parts(async || Ok(vec![0, 100]));
            let each = async |part: Part<PgTx>, first: i64| {
                let rows = part.step("load").read(records(first + 1..=first + 7));
                let rows = rows.chunks(3).max_rejects(1).map(async |n| match n % 100 {
                    5 => Err("it is a bad one".into()),
                    _ => Ok(n),
                });
                let write = async |tx: &mut PgTx, rows: &[i64]| {
                    let insert = sqlx::query("insert into rows select unnest($1::bigint[])");
                    insert.bind(rows).execute(&mut **tx).await?;
                    Ok(())
                };
                rows.write(write).await?;
                // Longer than until the next heartbeat.
                part.step("wait")
                    .run(async |_| {
                        sleep(10 * SHORT).await;
                        Ok(())
                    })
                    .await?;
                Ok(())
            };
            let counts = parts.each(2, each).await?;
            let mails = cx.step("mails").read(records(1..=5)).chunks(2);
            let send = async |_: &[i64], _| Err("the mail server is broken".into());
            if let Err(error) = mails.send(Doubt::Record, send).await {
                cx.go_on_without(error).await?;
            }
            Ok(counts.written)
        };
        let report = job.run(&store, work).await.expect("it has enough rights");
        assert_eq!(report.value, 12);
        let run = store.find("job", "1").await.expect("no answer");
        let run = run.expect("no run");
        assert_eq!((run.state.as_str(), run.left_out), ("completed", 1));
        assert_eq!((run.counts.rejected, run.counts.in_doubt), (2, 2));
    });
}

/// An alarm has a role that can read the tables and nothing else. It sees everything, and can change nothing.
#[test]
fn r40_a_role_that_may_only_read_sees_everything() {
    run(database(), async |db: &Postgres| {
        let (_, rights) = TABLES
            .split_once("create role shop_watch login;")
            .expect("no role");
        let (rights, _) = rights.split_once("```").expect("no end");
        let role = db.role(&rights.replace("shop_watch", "{role}")).await;
        let owner = db.process().await;
        run_for_calls(&owner, "left").await.expect("no run");
        whole_start(&owner, "done").await.expect("no run");
        let store = Pg::new(pool_options().connect_lazy_with(role));
        let does = async |args: &str| {
            let args = args.split(' ').map(Into::into).collect();
            let (mut out, mut errors) = (vec![], vec![]);
            let code = operate_into(&store, args, &mut out, &mut errors).await;
            let text = [out, errors].map(|text| String::from_utf8(text).expect("no text"));
            (code, text)
        };
        for (args, ends, says) in [
            ("runs", 0, "job  left  at work for "),
            ("runs --json", 0, "\"key\":\"left\""),
            ("show job left", 0, "left  at work"),
            ("show job --json", 0, "\"history\":"),
            ("rejects job done", 0, "it is broken"),
            ("check --late job=1h", 0, "all is well"),
            (
                "check --idle 0s --unclean --late other=1h",
                2,
                "unclean: job done",
            ),
            ("prepare", 0, "the tables have all"),
        ] {
            let (code, [out, errors]) = does(args).await;
            assert_eq!((code, &*errors), (ends, ""), "{args}");
            assert!(out.contains(says), "{args}: {out}");
        }
        for args in [
            "stop job left",
            "unblock job left",
            "abandon job left --yes",
            "again job done --yes",
            "drop-step job left left --yes",
            "delete 0s --yes",
        ] {
            let (code, [out, errors]) = does(args).await;
            assert_eq!((code, &*out), (1, ""), "{args}");
            assert!(errors.contains("permission denied"), "{args}: {errors}");
        }
    });
}

/// What a start has done for this step.
fn work(step: &str) -> Work {
    Work {
        step: step.into(),
        began: SHORT,
        ended: None,
        ending: None,
        failure: None,
        parts: 1,
        counts: Counts::default(),
        times: Times::default(),
    }
}

/// The rights that a program needs at the most.
const ALL_RIGHTS: &str = "grant usage on schema public to {role}; grant select, insert, update, delete on all tables in schema public to {role}";

/// A start with a step that has so many parts.
async fn start_with(store: &Pg, key: &str, step: &str, parts: usize) -> (StepId, i64) {
    static STARTS: AtomicI64 = AtomicI64::new(1);
    let start = STARTS.fetch_add(1, Relaxed);
    let opened = store.open("job", key, &Value::Null, start, MINUTE, false);
    let run = opened.await.expect("no run").run;
    let at = StepId {
        run,
        step: step.into(),
    };
    let inputs = vec![Value::Null; parts];
    let split = store.split(&at, start, &inputs, None, &[], &[]).await;
    assert_eq!(split.expect("no parts"), [""; 0]);
    (at, start)
}

/// Takes so many parts, after a step that was done before.
async fn take_some(store: &Pg, (at, start): &(StepId, i64), seen: &[String], count: i64) {
    static OWNERS: AtomicI64 = AtomicI64::new(1);
    for _ in 0..count {
        let owner = OWNERS.fetch_add(1, Relaxed);
        let taken = store.take(at, *start, owner, MINUTE, &[], seen).await;
        let taken = taken.expect("nothing was taken");
        assert!(matches!(taken, Take::Part(_)), "{taken:?}");
    }
}

/// To take one of 3,000 parts the server reads a few rows. It does so whatever it knows about the tables: nothing at all, that they were
/// empty, that there were other runs on which nobody works or somebody works on everything, or that they were tiny when the same process
/// has worked on a small step. The role does not own the tables, so it cannot tell the server to look at them once more.
#[test]
fn r11_a_take_reads_few_rows_whatever_the_server_knows_about_the_tables() {
    for known in ["nothing", "empty", "other runs", "busy ones", "tiny"] {
        run(database(), async |db: &Postgres| {
            let role = db.role(ALL_RIGHTS).await;
            let one = || PgPoolOptions::new().max_connections(1);
            let store = Pg::new(one().connect_lazy_with(role.clone()));
            let other = Pg::new(one().connect_lazy_with(role));
            let others = match known {
                "other runs" | "busy ones" => 20,
                _ => 0,
            };
            let mut takes = 0;
            for run in 0..others {
                let start = start_with(&other, &format!("other {run}"), "step", 50).await;
                if known == "busy ones" {
                    take_some(&other, &start, &[], 50).await;
                    takes += 50;
                }
            }
            if known != "nothing" {
                db.run("vacuum analyze").await;
            }
            if known == "tiny" {
                for step in 0..3 {
                    let small = start_with(&other, "small", &format!("step {step}"), 10).await;
                    take_some(&store, &small, &[], 10).await;
                    takes += 10;
                }
            }
            let start = start_with(&other, "key", "before", 0).await.1;
            let (at, _) = start_with(&other, "key", "step", 3_000).await;
            drop(other);
            let before = db.rows_read(takes - 30).await;
            take_some(&store, &(at, start), &["before".into()], 50).await;
            drop(store);
            let read = db.rows_read(takes + 50).await - before;
            // The first one of a process can still go by a plan from the time before the split.
            let most = if known == "tiny" { 60_000 } else { 10_000 };
            assert!(read < most, "{known}: {read} rows were read to take 50");
        });
    }
}

/// The server looks at the key of each part that a split makes, and it keeps its plans for that as long as the connection is there. After
/// some small splits these are plans for tiny tables, which read all rows for each key.
#[test]
fn r10_a_large_split_reads_few_rows_after_small_ones() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(1));
        db.run("vacuum analyze").await;
        for step in 0..3 {
            let small = start_with(&store, "small", &format!("step {step}"), 10).await;
            take_some(&store, &small, &[], 1).await;
        }
        start_with(&store, "key", "step", 3_000).await;
        drop(store);
        let read = db.rows_read(3).await;
        assert!(read < 50_000, "{read} rows were read to make 3,000 parts");
    });
}

/// Somebody has locked the table with the history, and nothing else. The note waits for that, and the heartbeat does not.
#[test]
fn r38_a_note_that_waits_does_not_hold_up_the_heartbeat() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let (at, start) = start_with(&store, "key", "step", 1).await;
        let mut other = db.connect().await;
        let lock = "begin; lock table batchwright_work in access exclusive mode";
        sqlx::raw_sql(lock).execute(&mut other).await.expect(lock);
        let work = [work("step")];
        let mut note = store.note(at.run, start, &work);
        let early = timeout(5 * SHORT, &mut note).await;
        assert!(early.is_err(), "it did not wait: {early:?}");
        for _ in 0..3 {
            let beat = timeout(SOON, store.beat(start, MINUTE, &[])).await;
            beat.expect("it waits for the note").expect("no answer");
        }
        sqlx::raw_sql("commit")
            .execute(&mut other)
            .await
            .expect("no end");
        note.await.expect("the table is free");
        assert_eq!(db.table("work").await.len(), 1);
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
/// may have and two more.
#[test]
fn r11_the_engine_has_two_connections_more_than_the_pool_may_have() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(2));
        store.prepare().await.expect("no tables");
        let before = processes(&store, 4).await;
        let mut used = vec![];
        for _ in 0..4 {
            used.push(begin(&store, MINUTE).await);
        }
        let fifth = timeout(5 * SHORT, store.unfinished(1, "", &[])).await;
        fifth.expect_err("there is a fifth one");
        for tx in used {
            store.rollback(tx).await;
        }
        assert_eq!(processes(&store, 4).await, before);

        let work = async |cx: Cx<PgTx>| {
            let mut processes = vec![];
            for n in 0..8 {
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

        one.open("job", "key", &Value::Null, 1, MINUTE, false)
            .await
            .expect("no run");
        one.prepare().await.expect("the tables are there");
        assert_eq!(
            db.table("run").await.len(),
            1,
            "`prepare` has removed a run"
        );

        db.set_version(Some(3)).await;
        let newer = one.prepare().await.expect_err("tables that are newer");
        assert_eq!(newer.kind(), ErrorKind::Tables, "{newer}");
    });
}

/// Something reads a table for a long time, as a backup does, and something is missing in the tables. To add it `prepare` has to wait for
/// that, and everybody who works waits behind it. So it gives way after a moment, and tries again until it cannot wait any longer.
#[test]
fn r6_prepare_lets_others_work_while_it_waits() {
    run_for(10 * MINUTE, database(), async |db: &Postgres| {
        db.make_older().await;
        let before = form(db).await;
        let mut backup = db.connect().await;
        let lock = "begin; lock table batchwright_start in access share mode";
        sqlx::raw_sql(lock).execute(&mut backup).await.expect(lock);
        // The heartbeat of 0.1.0, and how long it takes.
        let (mut beats, mut longest) = (0, Duration::ZERO);
        let beat = async {
            loop {
                let since = Instant::now();
                db.run("update batchwright_start set seen_at = clock_timestamp(); select from batchwright_run")
                    .await;
                (beats, longest) = (beats + 1, longest.max(since.elapsed()));
                sleep(SHORT / 10).await;
            }
        };
        let store = db.process().await;
        let mut prepared = Box::pin(store.prepare());
        tokio::select! {
            early = &mut prepared => panic!("it did not wait: {early:?}"),
            () = beat => unreachable!("it goes on for ever"),
            () = sleep(30 * SHORT) => {}
        }
        // For a busy computer this is more than the half second.
        assert!(
            beats > 10 && longest < 12 * SHORT,
            "{beats} beats, {longest:?}"
        );
        // While it waits once more, nothing happens any more but that time goes by.
        tokio::select! {
            early = &mut prepared => panic!("it did not wait: {early:?}"),
            () = db.another_waits(&[]) => {}
        }
        tokio::time::pause();
        let prepared = prepared.await;
        tokio::time::resume();
        let prepared = prepared.expect_err("the table is still in use");
        assert_eq!(prepared.kind(), ErrorKind::Unavailable);
        assert!(
            format!("{prepared:?}").contains("lock timeout"),
            "{prepared:?}"
        );
        assert_eq!(form(db).await, before, "a part of it was changed");

        let end = async {
            sleep(5 * SHORT).await;
            let end = sqlx::raw_sql("commit").execute(&mut backup).await;
            end.expect("the transaction has ended");
        };
        let (prepared, ()) = join(store.prepare(), end).await;
        prepared.expect("the table is free now");
        assert_ne!(form(db).await, before);
    });
}

/// A job of 0.1.0 is just saving a chunk with an item that was set aside. It has the row of its part, and needs that of the run for the
/// next statement. `prepare` takes the tables in the other order. It is not the job that has to give way, also if the server looks for
/// such a circle so early that it ends `prepare`.
#[test]
fn r6_prepare_gives_way_to_a_job_that_it_meets() {
    run(database(), async |db: &Postgres| {
        db.make_older().await;
        db.run(
            "insert into batchwright_run (job, key, params) values ('job', '1', 'null');
             insert into batchwright_step (run, step, parts, start) values (1, 'load', 1, 7);
             insert into batchwright_part (run, step, part, input) values (1, 'load', 0, 'null')",
        )
        .await;
        let mut job = db.connect().await;
        let save = "begin; update batchwright_part set seq = seq + 1";
        sqlx::raw_sql(save).execute(&mut job).await.expect(save);
        let goes_on = async {
            db.another_waits(&[]).await;
            let reject = "insert into batchwright_reject (run, step, part, position, kind, reason) values (1, 'load', 0, '2', 'work', 'bad');
                commit";
            let saved = sqlx::raw_sql(reject).execute(&mut job).await;
            saved.expect("the job had to give way");
        };
        let early = db.options.clone().options([("deadlock_timeout", "300ms")]);
        let store = Pg::new(PgPool::connect_lazy_with(early));
        let (prepared, ()) = join(store.prepare(), goes_on).await;
        prepared.expect("the job has ended");
        let (parts, rejects) = (db.table("part").await, db.table("reject").await);
        assert_eq!((&parts[0]["seq"], rejects.len()), (&Value::from(1), 1));
        let open = store.open("job", "2", &Value::Null, 1, MINUTE, false).await;
        open.expect("nothing is missing");
    });
}

/// The same with a start that is about to end, which waits for `prepare` before `prepare` waits for it. The server would end whoever has
/// waited for a second.
#[test]
fn r6_prepare_gives_way_before_the_server_ends_a_job() {
    run(database(), async |db: &Postgres| {
        db.make_older().await;
        db.run(
            "insert into batchwright_run (job, key, params) values ('job', '1', 'null');
             insert into batchwright_start (start, run, host) values (7, 1, 'here')",
        )
        .await;
        let (mut job, mut other) = (db.connect().await, db.connect().await);
        for (connection, sql) in [
            (
                &mut job,
                "begin; update batchwright_start set ending = 'failed'",
            ),
            (
                &mut other,
                "begin; lock table batchwright_part in row exclusive mode",
            ),
        ] {
            sqlx::raw_sql(sql).execute(connection).await.expect(sql);
        }
        let goes_on = async {
            db.another_waits(&[]).await;
            let prepare = db.waiting().await;
            let end = sqlx::raw_sql("update batchwright_run set round = 1; commit");
            let other = async {
                db.another_waits(&prepare).await;
                // Now `prepare` comes to the table that the job has.
                let end = sqlx::raw_sql("commit").execute(&mut other).await;
                end.expect("it cannot be ended");
            };
            let (ended, ()) = join(end.execute(&mut job), other).await;
            ended.expect("the job had to give way");
        };
        let store = db.process().await;
        let (prepared, ()) = join(store.prepare(), goes_on).await;
        prepared.expect("the job has ended");
        assert_eq!(db.table("start").await[0]["ending"], "failed");
    });
}

/// The process stands still in the middle of `prepare`, and the server ends its transaction, so that others do not wait for the tables. It
/// begins anew when it goes on.
#[test]
fn r6_prepare_begins_anew_if_it_stood_still() {
    run(database(), async |db: &Postgres| {
        db.make_older().await;
        let before = form(db).await;
        let (pool, line) = db.line_of(PgPoolOptions::new(), "alter table");
        let store = Pg::new(pool);
        line.hold();
        let stands_still = async {
            line.holds().await;
            sleep(25 * SHORT).await;
            line.go();
        };
        let (prepared, ()) = join(store.prepare(), stands_still).await;
        prepared.expect("nobody is in its way");
        assert_ne!(form(db).await, before);
    });
}

/// The tables are not in the first schema of the `search_path`. What is added has to be where they are.
#[test]
fn r6_what_is_added_goes_where_the_tables_are() {
    run(database(), async |db: &Postgres| {
        db.make_older().await;
        db.run("create schema first; create schema \"Second one\"")
            .await;
        for table in ["version", "run", "start", "step", "part", "lease", "reject"] {
            let moved = format!("alter table batchwright_{table} set schema \"Second one\"");
            let moved = sqlx::query(AssertSqlSafe(moved)).execute(&db.pool).await;
            moved.expect("the table cannot be moved");
        }
        let path = db
            .options
            .clone()
            .options([("search_path", "first,\"Second one\"")]);
        let store = Pg::new(PgPool::connect_lazy_with(path));
        for _ in 0..2 {
            store.prepare().await.expect("something is missing");
        }
        let opened = store.open("job", "1", &Value::Null, 1, MINUTE, false).await;
        opened.expect("nothing is missing");
        let schemas =
            "select distinct schemaname::text from pg_tables where tablename like 'batchwright%'";
        let schemas: Result<Vec<String>, _> = sqlx::query_scalar(schemas).fetch_all(&db.pool).await;
        assert_eq!(schemas.expect("no tables"), ["Second one"]);
    });
}

/// Two programs in one database, each with tables of its own. The `search_path` leads to neither of them, and a function of the job goes by
/// it. What the schemas are called makes no difference.
#[test]
fn the_tables_can_be_in_a_schema_of_their_own() {
    run(database(), async |db: &Postgres| {
        db.set_version(None).await;
        for (number, name) in [(1, "batch"), (2, "batchwright_one \"'; --")] {
            let store = db.process().await.schema(name);
            let missing = store.runs(&RunQuery::new()).await;
            let missing = missing.expect_err("nobody has made the tables");
            assert_eq!(missing.kind(), ErrorKind::Tables);
            for _ in 0..2 {
                store.prepare().await.expect("the tables cannot be made");
            }
            let job = Job::new("job", "1").run(&store, async |cx: Cx<PgTx>| {
                let rows = cx.step("rows").parts(async || Ok(vec![0, 10]));
                let rows = rows.each(2, async |part: Part<PgTx>, first: i64| {
                    Ok(part.tx(async |tx| db.put(tx, first + number).await).await?)
                });
                rows.await?;
                Ok(())
            });
            assert!(
                !job.await.expect("the job failed").already_completed,
                "{name}"
            );
            let runs = store.runs(&RunQuery::new()).await;
            assert_eq!(runs.expect("no runs").len(), 1, "{name}");
            let deleted = store.delete(Duration::ZERO).await;
            assert_eq!(deleted.expect("no answer"), 1, "{name}");
        }
        assert_eq!(db.rows().await, [1, 2, 11, 12]);
        let elsewhere = "select count(*) from pg_tables where tablename like 'batchwright%' and schemaname = 'public'";
        let elsewhere: Result<i64, _> = sqlx::query_scalar(elsewhere).fetch_one(&db.pool).await;
        assert_eq!(elsewhere.expect("no answer"), 0);
    });
}

/// The columns, keys and indexes of the tables, as the database has them.
async fn form(db: &Postgres) -> Vec<String> {
    let sql = "select format('%s.%s %s %s %s %s', table_name, column_name, ordinal_position, data_type, is_nullable,
            concat(column_default, identity_generation)) as line
        from information_schema.columns where table_name like 'batchwright%'
        union all select indexdef from pg_indexes where tablename like 'batchwright%'
        union all select format('%s %s', conrelid::regclass, pg_get_constraintdef(oid)) from pg_constraint
            where conrelid::regclass::text like 'batchwright%' and contype <> 'n'
        order by line";
    let form = sqlx::query_scalar(sql).fetch_all(&db.pool).await;
    form.expect("no tables")
}

/// A run of version 0.0.1 is open, and one of its items was set aside. A start refuses the tables and says what to do. After
/// that they are the same as new ones, and the run is carried on.
#[test]
fn r6_older_tables_are_brought_up_to_date() {
    run(database(), async |db: &Postgres| {
        let new = form(db).await;
        db.set_version(None).await;
        db.run(include_str!("tables-1.sql")).await;
        db.run(
            "insert into batchwright_run (job, key, params) values ('job', '1', 'null');
             insert into batchwright_step (run, step, parts, start) values (1, 'load', 1, 7);
             insert into batchwright_part (run, step, part, input, seq, source, position, read, written, rejected)
                values (1, 'load', 0, 'null', 1, '{\"key\":\"id\"}', '3', 3, 2, 1);
             insert into batchwright_lease (run, step, part) values (1, 'load', 0);
             insert into batchwright_reject (run, step, part, position, kind, reason) values (1, 'load', 0, '2', 'work', 'bad')",
        )
        .await;
        let work = async |cx: Cx<PgTx>| {
            let numbers = |after: Option<i64>| async move {
                let first = after.unwrap_or(0) + 1;
                Ok((first..=5).collect::<Vec<_>>())
            };
            let load = cx.step("load").read(pages("id", numbers, |n| *n));
            let write = async |tx: &mut PgTx, rows: &[i64]| {
                for row in rows {
                    db.put(tx, *row).await?;
                }
                Ok(())
            };
            Ok(load.max_rejects(1).write(write).await?)
        };
        let store = db.process().await;
        let refused = Job::new("job", 1).run(&store, work).await;
        let refused = refused.expect_err("the tables are older");
        assert_eq!(refused.kind(), ErrorKind::Tables, "{refused:?}");
        assert!(
            format!("{refused:?}").contains("`Pg::prepare`"),
            "{refused:?}"
        );

        for _ in 0..2 {
            store.prepare().await.expect("the tables cannot be changed");
        }
        assert_eq!(form(db).await, new);
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the run is not carried on").value;
        assert_eq!((counts.read, counts.written, counts.rejected), (5, 4, 1));
        assert_eq!(db.rows().await, [4, 5]);
        assert_eq!(db.table("reject").await[0]["id"], 1);
    });
}

/// A process with 0.1.0 was killed in the middle of two files, with items on their way out. All that it has left is in the file, and
/// the run is carried on as if the same program had begun it.
#[test]
fn r6_a_run_that_0_1_0_has_begun_is_carried_on() {
    run(database(), async |db: &Postgres| {
        db.set_version(None).await;
        db.run(include_str!("run-0.1.0/postgres.sql")).await;
        let store = db.process().await;
        store.prepare().await.expect("the tables cannot be changed");
        half::is_carried_on(db, "half-postgres").await;
    });
}

/// A process of version 0.0.1 is at work while somebody brings the tables up to date, and is heard of all the time, as that version
/// does it. A start that wants to be alone is refused beside it, and whoever looks at the run sees that it is worked on.
#[test]
fn r6_a_process_of_an_older_version_still_counts_as_alive_after_the_upgrade() {
    run(database(), async |db: &Postgres| {
        db.set_version(None).await;
        db.run(include_str!("tables-1.sql")).await;
        db.run(
            "insert into batchwright_run (job, key, params) values ('job', '1', 'null');
             insert into batchwright_start (start, run, host) values (7, 1, 'old')",
        )
        .await;
        let store = db.process().await;
        store.prepare().await.expect("the tables cannot be changed");
        let old = async {
            loop {
                db.run("update batchwright_start set seen_at = clock_timestamp() where start = 7")
                    .await;
                sleep(SHORT).await;
            }
        };
        let new = async {
            let runs = store.runs(&RunQuery::new()).await.expect("no runs");
            let last = runs[0].last_start.clone().expect("it has begun");
            let job = Job::new("job", 1).alone().lease(Duration::from_secs(1));
            let alone = job.run(&store, async |_| Ok(())).await;
            (last.is_alive, alone.map(drop).map_err(|e| e.kind()))
        };
        let seen = tokio::select! {
            seen = new => seen,
            () = old => unreachable!("it goes on for ever"),
        };
        assert_eq!(seen, (true, Err(ErrorKind::Running)));
    });
}

/// Nobody writes these, but the table takes them.
#[test]
fn r6_a_version_that_never_was_is_refused() {
    run(database(), async |db: &Postgres| {
        for version in [i32::MIN, -1, 0, i32::MAX] {
            db.set_version(Some(version)).await;
            let refused = db.process().await.prepare().await;
            let refused = refused.expect_err("there is no such version");
            assert_eq!(refused.kind(), ErrorKind::Tables, "{version}: {refused:?}");
        }
    });
}

/// A start has seen that there is a run, and somebody deletes that before the start has read it. So it makes the run.
#[test]
fn r5_a_start_makes_a_run_that_was_deleted_just_now() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let open = async |store: &Pg, start: i64, alone: bool| {
            let opened = store.open("job", "key", &Value::Null, start, MINUTE, alone);
            opened.await.expect("the run cannot be opened")
        };
        for (first, late, alone) in [(1, 2, false), (3, 4, true)] {
            let old = open(&store, first, false).await.run;
            let ending = Ending::Completed(Value::Null);
            let left = store.finish(old, first, &ending, &[]).await;
            assert_eq!(undone(left.expect("no answer")), [""; 0]);
            let (pool, line) = db.line_of(PgPoolOptions::new(), "params::text");
            let slow = Pg::new(pool);
            line.hold();
            let delete = async {
                line.holds().await;
                let deleted = store.delete(Duration::ZERO).await;
                line.go();
                deleted.expect("the run cannot be deleted")
            };
            let (opened, deleted) = join(open(&slow, late, alone), delete).await;
            assert_eq!((deleted, opened.state), (1, RunState::Open));
            assert_ne!(opened.run, old);
            store.abandon("job", "key").await.expect("it is open");
            store.delete(Duration::ZERO).await.expect("no answer");
        }
    });
}

/// Capturing changes needs a publication, often for all tables. The statement of docs/tables.md that deletes old runs works all the
/// same, and so does the upgrade.
#[test]
fn old_runs_can_be_deleted_where_the_changes_of_all_tables_are_published() {
    run(database(), async |db: &Postgres| {
        db.set_version(None).await;
        db.run(include_str!("tables-1.sql")).await;
        db.run("create publication everything for all tables").await;
        let store = db.process().await;
        store.prepare().await.expect("the tables cannot be changed");
        let work = async |cx: Cx<PgTx>| {
            let one = |after: Option<i64>| async move { Ok(vec![1; usize::from(after.is_none())]) };
            let load = cx.step("load").read(pages("id", one, |n| *n));
            let load = load
                .max_rejects(1)
                .map(async |_| Err::<i64, _>("bad".into()));
            Ok(load.write(async |_, _| Ok(())).await?.rejected)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        assert_eq!(done.expect("the job failed").value, 1);
        db.run("update batchwright_run set ended_at = now() - interval '100 days'")
            .await;
        db.run("delete from batchwright_run where state <> 'open' and ended_at < now() - interval '90 days'")
            .await;
        for table in ["run", "start", "step", "part", "reject"] {
            assert!(db.table(table).await.is_empty(), "{table}");
        }
    });
}

/// The heartbeat changes the row of the lease all the time, and a transaction of a higher level must not touch a row that has
/// changed since it began. So these could never be committed if they took longer than the time between two heartbeats.
#[test]
fn r9_a_function_can_take_long_whatever_its_isolation_level() {
    run(database(), async |db: &Postgres| {
        for (key, level) in [
            (1, "read committed"),
            (2, "repeatable read"),
            (3, "serializable"),
        ] {
            let store = db.store(PgPoolOptions::new());
            let slowly = async |tx: &mut PgTx, row: i64| {
                let choose = AssertSqlSafe(format!("set transaction isolation level {level}"));
                sqlx::raw_sql(choose).execute(&mut **tx).await?;
                db.put(tx, row).await?;
                sqlx::raw_sql("select pg_sleep(0.8)")
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            let work = async |cx: Cx<PgTx>| {
                cx.step("tx")
                    .tx(async |tx| slowly(tx, 10 * key).await)
                    .await?;
                let one =
                    |after: Option<i64>| async move { Ok(vec![1; usize::from(after.is_none())]) };
                let load = cx.step("load").read(pages("id", one, |n| *n));
                load.write(async |tx, _| slowly(tx, 10 * key + 1).await)
                    .await?;
                let leases = sqlx::query_scalar("select count(*) from batchwright_lease");
                Ok(leases.fetch_one(&db.pool).await?)
            };
            let job = Job::new("job", key).lease(Duration::from_secs(1));
            let done = job.patience(5 * SHORT).run(&store, work).await;
            let leases: i64 = done.expect(level).value;
            assert_eq!(leases, 0, "{level}");
        }
        assert_eq!(db.rows().await, [10, 11, 20, 21, 30, 31]);
    });
}

/// A process can die after the last save of a part and before it has taken the lease away. It means nothing then: the step is
/// done, the next one begins, and the run is completed.
#[test]
fn r7_the_lease_of_a_part_that_is_done_means_nothing() {
    run(database(), async |db: &Postgres| {
        for (owner, until) in [(0, "-infinity"), (99, "-infinity"), (99, "infinity")] {
            let store = db.process().await;
            let work = async |cx: Cx<PgTx>, last: bool| {
                cx.step("first").tx(async |_| Ok(())).await?;
                let files = cx.step("files").parts(async || Ok(vec![1, 2]));
                files
                    .each(1, async |part, _: i64| {
                        Ok(part.tx(async |_| Ok(())).await?)
                    })
                    .await?;
                if last {
                    cx.step("last").tx(async |_| Ok(())).await?;
                }
                Ok(())
            };
            let key = format!("{owner} {until}");
            let failed = Job::new("job", &key)
                .run(&store, async |cx| {
                    work(cx, false).await?;
                    Err::<(), _>("not yet".into())
                })
                .await;
            failed.expect_err("the first start does not come to the end");
            for (step, part) in [("first", 0), ("files", 1)] {
                let left = "insert into batchwright_lease (run, step, part, owner, until)
                    select max(run), $1, $2, $3 + $2, $4::timestamptz from batchwright_run";
                let left = sqlx::query(left).bind(step).bind(part);
                let left = left.bind(owner).bind(until).execute(&db.pool).await;
                left.expect("no lease");
            }
            let job = Job::new("job", &key).lease(Duration::from_secs(1));
            let done = timeout(20 * SHORT, job.run(&store, async |cx| work(cx, true).await)).await;
            let done = done.expect("somebody waits for a part that is done");
            let _ = done.expect(&key);
            let left = db.table("lease").await;
            assert!(left.is_empty(), "the run is completed: {left:?}");
        }
    });
}

/// Eight parts, and connections for two of them. The others wait for longer than a start tries again, and also for longer than one
/// call may take. A step beside them takes its part and saves it before the next ones have their turn.
#[test]
fn r15_parts_that_wait_for_a_connection_do_not_fail() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(2));
        let since = Instant::now();
        let work = async |cx: Cx<PgTx>| {
            let begun = AtomicI64::new(0);
            let long = cx.step("long").parts(async || Ok((1..=8).collect()));
            let long = long.each(8, async |part, row: i64| {
                let work = async |tx: &mut PgTx| {
                    begun.fetch_add(1, Relaxed);
                    db.put(tx, row).await?;
                    let slow = sqlx::raw_sql("select pg_sleep(0.8)");
                    slow.execute(&mut **tx).await?;
                    Ok(())
                };
                Ok(part.tx(work).await?)
            });
            let short = async {
                sleep(SHORT).await;
                let short = cx.step("short").run(async |_| Ok(())).await;
                let begun = begun.load(Relaxed);
                assert!(begun <= 4, "{begun} functions have begun before it");
                short
            };
            tokio::try_join!(long, short)?;
            Ok(())
        };
        let job = Job::new("job", 1).lease(Duration::from_secs(1));
        let done = job.patience(5 * SHORT).run(&store, work).await;
        let _ = done.expect("the database is healthy");
        assert_eq!(db.rows().await, (1..=8).collect::<Vec<_>>());
        assert!(since.elapsed() > 31 * SHORT, "more than two at once");
    });
}

/// Every tenth row is there already. With a savepoint for each item the function finds them itself, and each chunk is saved once.
#[test]
fn r21_a_function_finds_the_bad_rows_with_savepoints() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows select generate_series(10, 200, 10)")
            .await;
        let store = db.store(PgPoolOptions::new());
        let page = async |after: Option<i64>| {
            let next = after.unwrap_or(0) + 1;
            Ok::<_, batchwright::BoxError>((next..=200).take(100).collect::<Vec<_>>())
        };
        let work = async |cx: Cx<PgTx>| {
            let items = cx.step("step").read(pages("id", page, |id| *id));
            let items = items.chunks(100).max_rejects(20);
            let write = async |tx: &mut PgTx, items: &[i64]| {
                let mut results = vec![];
                for id in items {
                    let mut savepoint = tx.begin().await?;
                    let insert = sqlx::query("insert into rows values ($1)").bind(id);
                    let written = insert.execute(&mut *savepoint).await;
                    match written {
                        Ok(_) => savepoint.commit().await?,
                        Err(_) => savepoint.rollback().await?,
                    }
                    results.push(written.map(drop).map_err(Into::into));
                }
                Ok(results)
            };
            Ok(items.write_each(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the good rows can be written").value;
        assert_eq!(
            (counts.read, counts.written, counts.rejected),
            (200, 180, 20)
        );
        assert_eq!(db.rows().await, (1..=200).collect::<Vec<_>>());
        let rejects = db.table("reject").await;
        assert!(rejects.iter().all(|r| r["kind"] == "write"), "{rejects:?}");
        let reason = rejects[0]["reason"].as_str().unwrap_or_default();
        assert!(reason.contains("(id)=(10) already exists"), "{reason}");
        assert_eq!(
            db.table("part").await[0]["seq"],
            3,
            "two chunks and the end"
        );
    });
}

/// The numbers from 1 on, in pages of 100.
fn up_to(last: i64) -> impl batchwright::Source<Item = i64> {
    let page = move |after: Option<i64>| {
        let next = after.unwrap_or(0) + 1;
        ready(Ok((next..=last).take(100).collect::<Vec<_>>()))
    };
    pages("id", page, |id| *id)
}

/// The positions of the items that were set aside in the last run.
async fn set_aside(db: &Postgres) -> Vec<i64> {
    let sql = "select (position::text)::bigint from batchwright_reject
        where run = (select max(run) from batchwright_run) order by id";
    let set_aside = sqlx::query_scalar(sql).fetch_all(&db.pool).await;
    set_aside.expect("no rejects")
}

/// Many writers put their rows into a temporary table first, and it goes with the transaction. In one with two calls the second one would
/// find the rows of the first, and write them once more. Nobody would notice, because this table of orders has no key. Or it could not
/// make its table again.
#[test]
fn r21_a_writer_with_a_temporary_table_writes_each_row_once() {
    run(database(), async |db: &Postgres| {
        db.run("create table orders (kind bigint, id bigint, amount bigint check (amount > 0))")
            .await;
        let bad = [7, 8, 120, 199];
        for (kind, make) in [
            "create temporary table staging (id bigint, amount bigint) on commit drop",
            "create temporary table if not exists staging (id bigint, amount bigint) on commit drop",
            "create temporary table if not exists staging (id bigint, amount bigint) on commit delete rows",
        ]
        .into_iter()
        .enumerate()
        {
            let store = db.store(PgPoolOptions::new());
            let calls = AtomicI64::new(0);
            let work = async |cx: Cx<PgTx>| {
                let write = async |tx: &mut PgTx, ids: &[i64]| {
                    calls.fetch_add(1, Relaxed);
                    sqlx::raw_sql(make).execute(&mut **tx).await?;
                    let amounts = ids.iter().map(|id| if bad.contains(id) { -id } else { *id });
                    let amounts: Vec<_> = amounts.collect();
                    sqlx::query("insert into staging select * from unnest($1::bigint[], $2::bigint[])")
                        .bind(ids)
                        .bind(amounts)
                        .execute(&mut **tx)
                        .await?;
                    sqlx::query("insert into orders select $1, id, amount from staging")
                        .bind(kind as i64)
                        .execute(&mut **tx)
                        .await?;
                    Ok(())
                };
                let items = cx.step("load").read(up_to(200)).chunks(200).max_rejects(4);
                Ok(items.write(write).await?)
            };
            let done = Job::new("job", kind as i64).run(&store, work).await;
            let counts = done.expect(make).value;
            assert_eq!((counts.written, counts.rejected), (196, 4), "{make}");
            assert_eq!(set_aside(db).await, bad, "{make}");
            let written = "select id from orders where kind = $1 order by id";
            let written: Vec<i64> = sqlx::query_scalar(written)
                .bind(kind as i64)
                .fetch_all(&db.pool)
                .await
                .expect("no orders");
            let good: Vec<_> = (1..=200).filter(|id| !bad.contains(id)).collect();
            assert_eq!(written, good, "{make}");
            // Nobody has to do without savepoints because of the table.
            assert!(calls.into_inner() < 60, "{make}");
        }
    });
}

/// The level has to be chosen in front of everything else, and not behind a savepoint. So the writer fails there, and is called without one.
/// If the level comes from the database, it is in the way of nobody.
#[test]
fn r21_bad_rows_are_found_at_every_isolation_level() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows values (13), (14), (77)").await;
        let levels = ["read committed", "repeatable read", "serializable"];
        for (n, level) in (1..).zip(levels) {
            for chooses in [true, false] {
                let options = db.options.clone();
                let options = match chooses {
                    true => options,
                    false => options.options([("default_transaction_isolation", level)]),
                };
                let store = Pg::new(PgPool::connect_lazy_with(options));
                let first = 1000 * n + 100 * i64::from(chooses);
                let work = async |cx: Cx<PgTx>| {
                    let write = async |tx: &mut PgTx, ids: &[i64]| {
                        if chooses {
                            let choose = format!("set transaction isolation level {level}");
                            sqlx::raw_sql(AssertSqlSafe(choose))
                                .execute(&mut **tx)
                                .await?;
                        }
                        let now =
                            sqlx::query_scalar("select current_setting('transaction_isolation')");
                        let now: String = now.fetch_one(&mut **tx).await?;
                        assert_eq!(now, level);
                        for id in ids {
                            let row = if [13, 14, 77].contains(id) {
                                *id
                            } else {
                                first + id
                            };
                            db.put(tx, row).await?;
                        }
                        Ok(())
                    };
                    let items = cx.step("load").read(up_to(80)).max_rejects(3);
                    Ok(items.write(write).await?)
                };
                let done = Job::new("job", first).run(&store, work).await;
                let text = format!("{level}, chosen by the writer: {chooses}");
                let counts = done.expect(&text).value;
                assert_eq!((counts.written, counts.rejected), (77, 3), "{text}");
                assert_eq!(set_aside(db).await, [13, 14, 77], "{text}");
                let written = db.rows_between(first, first + 100).await;
                assert_eq!(written.len(), 77, "{text}");
            }
        }
    });
}

/// What is refused while a bad row is looked for is taken back, and the next call has the same transaction. Only what is written, and the
/// last call before a row is blamed, have one of their own.
#[test]
fn r21_what_is_refused_costs_no_transaction() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows values (5)").await;
        let store = db.store(PgPoolOptions::new());
        let calls = RefCell::new(vec![]);
        let work = async |cx: Cx<PgTx>| {
            let write = async |tx: &mut PgTx, ids: &[i64]| {
                let number = sqlx::query_scalar("select txid_current()");
                let number: i64 = number.fetch_one(&mut **tx).await?;
                let insert = sqlx::query("insert into rows select unnest($1::bigint[])");
                let written = insert.bind(ids).execute(&mut **tx).await;
                let call = (number, ids.to_vec(), written.is_ok());
                calls.borrow_mut().push(call);
                written?;
                Ok(())
            };
            let items = cx.step("load").read(up_to(8)).max_rejects(1);
            Ok(items.write(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        assert_eq!(done.expect("the job failed").value.rejected, 1);
        let calls = calls.into_inner();
        let what: Vec<_> = calls.iter().map(|(_, ids, ok)| (&**ids, *ok)).collect();
        let expected: [(&[i64], bool); 7] = [
            (&[1, 2, 3, 4, 5, 6, 7, 8], false),
            (&[1, 2, 3, 4], true),
            (&[5, 6, 7, 8], false),
            (&[5, 6], false),
            (&[5], false),
            (&[5], false),
            (&[6, 7, 8], true),
        ];
        assert_eq!(what, expected);
        let of = |call: usize| calls[call].0;
        assert!(of(2) == of(3) && of(3) == of(4), "{calls:?}");
        let others = HashSet::from([0, 1, 2, 5, 6].map(of));
        assert_eq!(others.len(), 5, "{calls:?}");
    });
}

/// A writer has savepoints of its own, by hand and with sqlx, and leaves some of them open. That of the engine is in front of all of them,
/// so what is refused goes away as a whole.
#[test]
fn r21_the_savepoints_of_a_writer_are_its_own() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows values (5), (30)").await;
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let write = async |tx: &mut PgTx, ids: &[i64]| {
                sqlx::raw_sql("savepoint mine; savepoint _sqlx_savepoint_1")
                    .execute(&mut **tx)
                    .await?;
                let mut inner = tx.begin().await?;
                let insert = sqlx::query("insert into rows select unnest($1::bigint[]) + 1000");
                insert.bind(ids).execute(&mut *inner).await?;
                let mut deeper = inner.begin().await?;
                let insert = sqlx::query("insert into rows select unnest($1::bigint[])");
                // If this fails, both are rolled back with the next statement.
                insert.bind(ids).execute(&mut *deeper).await?;
                deeper.commit().await?;
                inner.commit().await?;
                sqlx::raw_sql("savepoint mine").execute(&mut **tx).await?;
                Ok(())
            };
            let items = cx.step("load").read(up_to(40)).max_rejects(2);
            Ok(items.write(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the job failed").value;
        assert_eq!((counts.written, counts.rejected), (38, 2));
        assert_eq!(set_aside(db).await, [5, 30]);
        let good =
            |first: i64| (first + 1..=first + 40).filter(move |n| ![5, 30].contains(&(n - first)));
        let expected: Vec<_> = (1..=40).chain(good(1000)).collect();
        assert_eq!(db.rows().await, expected);
    });
}

/// A writer that commits, begins another transaction and fails there: its rows would be written twice by another call. The savepoint has
/// ended with the first transaction, whatever the second one is like.
#[test]
fn r20_a_writer_that_goes_on_in_another_transaction_is_not_called_again() {
    run(database(), async |db: &Postgres| {
        let fails = "insert into rows select 1 from generate_series(1, 2)";
        for (n, ends) in (1..).zip(["commit", "commit; begin", "rollback; begin", "rollback"]) {
            let store = db.store(PgPoolOptions::new());
            let calls = AtomicI64::new(0);
            let work = async |cx: Cx<PgTx>| {
                let write = async |tx: &mut PgTx, ids: &[i64]| {
                    calls.fetch_add(1, Relaxed);
                    if ids.len() == 40 {
                        return Err(bad("there are too many of them"));
                    }
                    db.put(tx, 100 * n + ids[0]).await?;
                    sqlx::raw_sql(ends).execute(&mut **tx).await?;
                    sqlx::raw_sql(fails).execute(&mut **tx).await?;
                    Ok(())
                };
                let items = cx.step("load").read(up_to(40)).max_rejects(40);
                Ok(items.write(write).await?)
            };
            let done = Job::new("job", n).run(&store, work).await;
            let error = done.expect_err("the writer has ended the transaction");
            assert_eq!(error.kind(), ErrorKind::Misuse, "`{ends}`: {error:?}");
            assert_eq!(calls.into_inner(), 2, "`{ends}`");
            assert_eq!(set_aside(db).await, [0; 0], "`{ends}`");
            let written = db.rows_between(100 * n, 100 * n + 100).await.len();
            assert_eq!(written, usize::from(ends.starts_with("commit")), "`{ends}`");
        }
    });
}

/// The statement in the documentation of `write_each`. Some rows are there already, and some keys come twice in a chunk.
#[test]
fn r21_one_statement_says_which_rows_were_written() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows values (3), (50)").await;
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            // 101 to 110 have the keys of 1 to 10.
            let items = cx.step("load").read(up_to(110)).chunks(60).max_rejects(99);
            let write = async |tx: &mut PgTx, items: &[i64]| {
                let ids: Vec<_> = items.iter().map(|n| (n - 1) % 100 + 1).collect();
                let insert = "insert into rows select * from unnest($1::bigint[]) on conflict do nothing returning id";
                let new = sqlx::query_scalar(insert).bind(&ids);
                let new: Vec<i64> = new.fetch_all(&mut **tx).await?;
                let mut new: HashSet<_> = new.into_iter().collect();
                let results = ids.iter().map(|id| match new.remove(id) {
                    true => Ok(()),
                    false => Err(format!("there is an order {id} already").into()),
                });
                Ok(results.collect())
            };
            Ok(items.write_each(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the job failed").value;
        assert_eq!((counts.written, counts.rejected), (98, 12));
        let expected: Vec<_> = [3, 50].into_iter().chain(101..=110).collect();
        assert_eq!(set_aside(db).await, expected);
        assert_eq!(db.rows().await, (1..=100).collect::<Vec<_>>());
    });
}

/// What becomes of the rows from 1 on if the function has two statements for each, and the second one is refused for some. So there is
/// something to undo of each bad row. Returns how often the function was called, and how many savepoints have rows.
async fn write_with_each(db: &Postgres, last: i64, chunks: usize, bad: &[i64]) -> (i64, i64) {
    db.run("delete from rows; insert into rows values (-1)")
        .await;
    let store = db.store(PgPoolOptions::new());
    let calls = AtomicI64::new(0);
    let work = async |cx: Cx<PgTx>| {
        let items = cx.step("load").read(up_to(last)).chunks(chunks);
        let write = async |tx: &mut PgTx, ids: &[i64]| {
            let each = postgres::each(tx, ids, async |tx, id| {
                calls.fetch_add(1, Relaxed);
                db.put(tx, *id).await?;
                let second = if bad.contains(id) { -1 } else { 10_000 + id };
                db.put(tx, second).await
            });
            each.await
        };
        let counts = items.max_rejects(u64::MAX).write_each(write).await?;
        Ok(counts)
    };
    let job = Job::new("each", new_name());
    let counts = job.run(&store, work).await.expect("the job failed").value;
    let good: Vec<_> = (1..=last).filter(|id| !bad.contains(id)).collect();
    let text = format!("{last} in chunks of {chunks}, bad {bad:?}");
    let expected = (last as u64, good.len() as u64, bad.len() as u64);
    assert_eq!(
        (counts.read, counts.written, counts.rejected),
        expected,
        "{text}"
    );
    assert_eq!(set_aside(db).await, bad, "{text}");
    let second = good.iter().map(|id| 10_000 + id);
    let expected: Vec<_> = [-1]
        .into_iter()
        .chain(good.iter().copied())
        .chain(second)
        .collect();
    assert_eq!(db.rows().await, expected, "{text}");
    // Each of them has its own number for what it writes.
    let savepoints = "select count(distinct xmin::text) from rows where id > 0";
    let savepoints = sqlx::query_scalar(savepoints).fetch_one(&db.pool);
    (calls.into_inner(), savepoints.await.expect("no rows"))
}

/// Each item is written as a whole or not at all, wherever the bad ones are, and each chunk is saved once. A good item is written twice at
/// most, or a few times if several are bad around it.
#[test]
fn r21_each_item_is_written_or_undone_by_itself() {
    run(database(), async |db: &Postgres| {
        let all: Vec<i64> = (1..=120).collect();
        let every_third: Vec<i64> = (1..=40).map(|n| 3 * n).collect();
        for (last, chunks, bad, most) in [
            (250, 250, &[][..], 250),
            (250, 250, &[1], 250),
            (250, 250, &[100], 352),
            (250, 250, &[101], 351),
            (250, 250, &[250], 302),
            (250, 100, &[57, 58, 60, 199, 250], 500),
            (120, 120, &every_third, 240),
            (120, 120, &all, 120),
            (1, 1, &[1], 1),
        ] {
            let (calls, savepoints) = write_with_each(db, last, chunks, bad).await;
            let text = format!("{last} in chunks of {chunks}, bad {bad:?}");
            assert!(calls <= most, "{calls} calls, {text}");
            let most = (last + 99) / 100 + 2 * bad.len() as i64;
            assert!(savepoints <= most, "{savepoints} savepoints, {text}");
        }
        for seq in db.table("part").await.iter().map(|part| &part["seq"]) {
            assert!(seq.as_i64().is_some_and(|seq| seq <= 3), "{seq} saves");
        }
    });
}

/// Two rows of a chunk hurt each other: the one that was read first is written, and the other one is to blame. A row needs the one before it:
/// if that one is bad, both are.
#[test]
fn r21_each_blames_the_right_one_of_two_items() {
    run(database(), async |db: &Postgres| {
        db.run(
            "create table orders (id bigint primary key, code bigint unique, parent bigint references orders, amount bigint check (amount > 0))",
        )
        .await;
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let items = cx.step("load").read(up_to(150)).chunks(150).max_rejects(9);
            let write = async |tx: &mut PgTx, ids: &[i64]| {
                let each = postgres::each(tx, ids, async |tx, id| {
                    // 90 has the code of 20, and 120 that of 90, which is free because 90 is not there. 30 has no amount, 31 needs 30, and 32
                    // needs 31. 140 needs 20.
                    let code = [(90, 20), (120, 90)].iter().find(|(n, _)| n == id);
                    let code = code.map_or(*id, |(_, code)| *code);
                    let parent = match id {
                        31 | 32 => Some(id - 1),
                        140 => Some(20),
                        _ => None,
                    };
                    let insert = sqlx::query("insert into orders values ($1, $2, $3, $4)");
                    let insert = insert.bind(id).bind(code).bind(parent);
                    let amount = if *id == 30 { 0 } else { *id };
                    insert.bind(amount).execute(&mut **tx).await?;
                    Ok(())
                });
                each.await
            };
            Ok(items.write_each(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the job failed").value;
        assert_eq!((counts.written, counts.rejected), (146, 4));
        assert_eq!(set_aside(db).await, [30, 31, 32, 90]);
    });
}

/// A deadlock undoes everything, and a wrong statement or a wrong password would be there for the next item as well. So these end the call,
/// and no item is to blame. An error that the function has made itself is about the item, like one that it marks as such.
#[test]
fn r21_each_ends_with_an_error_that_is_not_about_an_item() {
    run(database(), async |db: &Postgres| {
        let passes = "do $$ begin raise exception 'a deadlock' using errcode = '40P01'; end $$";
        let wrong = "insert into nowhere values (1)";
        for (n, what) in (1..).zip(["passes", "wrong", "fatal", "a text", "bad"]) {
            let store = db.store(PgPoolOptions::new());
            let calls = AtomicI64::new(0);
            let first = 1000 * n;
            let work = async |cx: Cx<PgTx>| {
                let items = cx.step("load").read(up_to(9)).max_rejects(9);
                let write = async |tx: &mut PgTx, ids: &[i64]| {
                    calls.fetch_add(1, Relaxed);
                    let is_first = calls.load(Relaxed) == 1;
                    let each = postgres::each(tx, ids, async |tx, id| {
                        db.put(tx, first + id).await?;
                        if *id != 5 {
                            return Ok(());
                        }
                        match what {
                            "passes" if is_first => {
                                sqlx::raw_sql(passes).execute(&mut **tx).await?;
                            }
                            "wrong" => {
                                sqlx::raw_sql(wrong).execute(&mut **tx).await?;
                            }
                            "fatal" => return Err(fatal("the password is wrong")),
                            "a text" => return Err("5 has no customer".into()),
                            "bad" => {
                                let wrong = sqlx::raw_sql(wrong).execute(&mut **tx).await;
                                wrong.map_err(bad)?;
                            }
                            _ => {}
                        }
                        Ok(())
                    });
                    each.await
                };
                Ok(items.write_each(write).await?)
            };
            let done = Job::new("job", n).run(&store, work).await;
            let written = db.rows_between(first, first + 100).await;
            match what {
                "passes" => {
                    assert_eq!(done.expect(what).value.written, 9);
                    assert_eq!(calls.into_inner(), 2, "the whole chunk is written again");
                }
                "a text" | "bad" => {
                    let counts = done.expect(what).value;
                    assert_eq!((counts.written, counts.rejected), (8, 1), "{what}");
                    assert_eq!(set_aside(db).await, [5], "{what}");
                }
                _ => {
                    let error = done.expect_err(what);
                    assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
                    let says = if what == "wrong" {
                        "nowhere"
                    } else {
                        "the password"
                    };
                    assert!(format!("{error:?}").contains(says), "{error:?}");
                    assert_eq!(written, [0; 0], "{what}");
                    assert_eq!(set_aside(db).await, [0; 0], "{what}");
                }
            }
        }
    });
}

/// Also in a step without items, and inside of itself: an order with its lines. The bad line goes away alone, and the order of which the
/// customer is not there goes away with all its lines. So does the one for which the lines end with an error that is about all of them.
#[test]
fn r21_each_can_be_inside_of_another_one() {
    run(database(), async |db: &Postgres| {
        db.run("insert into rows values (21), (30)").await;
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let work = async |tx: &mut PgTx| {
                let mut bad = vec![];
                let orders = postgres::each(tx, &[10, 20, 30, 40, 50], async |tx, order| {
                    db.put(tx, order + 5).await?;
                    let lines = [order + 1, order + 2, order + 3];
                    let lines = postgres::each(tx, &lines, async |tx, line| {
                        db.put(tx, *line).await?;
                        if *order == 50 {
                            return Err(fatal("the book of prices is closed"));
                        }
                        Ok(())
                    });
                    let lines = lines.await.map_err(|e| format!("no lines: {e}"))?;
                    let lines = lines.iter().filter(|line| line.is_err()).count();
                    db.put(tx, *order).await?;
                    sqlx::query("insert into late values ($1)")
                        .bind(lines as i64 + order)
                        .execute(&mut **tx)
                        .await?;
                    Ok(())
                });
                for (order, written) in [10, 20, 30, 40, 50].into_iter().zip(orders.await?) {
                    bad.extend(written.is_err().then_some(order));
                }
                db.put(tx, 99).await?;
                Ok(bad)
            };
            Ok(cx.step("orders").tx(work).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let bad: Vec<i64> = done.expect("the job failed").value;
        assert_eq!(bad, [30, 50]);
        let expected = [
            10, 11, 12, 13, 15, 20, 21, 22, 23, 25, 30, 40, 41, 42, 43, 45, 99,
        ];
        assert_eq!(db.rows().await, expected);
        let late: Vec<i64> = sqlx::query_scalar("select id from late order by id")
            .fetch_all(&db.pool)
            .await
            .expect("no rows");
        assert_eq!(late, [10, 21, 40], "the lines that were refused");
    });
}

/// The database only checks these at the end of the transaction, so nothing is found here. Then the engine looks for the item, and the
/// function gets fewer of them.
#[test]
fn r21_each_leaves_what_is_checked_at_the_end_to_the_engine() {
    run(database(), async |db: &Postgres| {
        db.run("insert into late values (6)").await;
        let store = db.store(PgPoolOptions::new());
        let work = async |cx: Cx<PgTx>| {
            let items = cx.step("load").read(up_to(9)).max_rejects(2);
            let write = async |tx: &mut PgTx, ids: &[i64]| {
                let each = postgres::each(tx, ids, async |tx, id| {
                    let insert = sqlx::query("insert into late values ($1)").bind(id);
                    insert.execute(&mut **tx).await?;
                    db.put(tx, if *id == 3 { -3 } else { *id }).await?;
                    if *id == 3 {
                        Err("3 is odd".into())
                    } else {
                        Ok(())
                    }
                });
                each.await
            };
            Ok(items.write_each(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the job failed").value;
        assert_eq!((counts.written, counts.rejected), (7, 2));
        assert_eq!(set_aside(db).await, [3, 6]);
        assert_eq!(db.rows().await, [1, 2, 4, 5, 7, 8, 9]);
    });
}

/// The function for an item ends the transaction. What is done after that would be there whatever becomes of the chunk.
#[test]
fn r20_the_function_for_each_item_leaves_the_transaction_open() {
    run(database(), async |db: &Postgres| {
        for (n, ends) in (1..).zip(["commit", "rollback", "commit; begin", "rollback; begin"]) {
            for fails in [false, true] {
                let store = db.store(PgPoolOptions::new());
                let calls = AtomicI64::new(0);
                let work = async |cx: Cx<PgTx>| {
                    let items = cx.step("load").read(up_to(3)).max_rejects(3);
                    let write = async |tx: &mut PgTx, ids: &[i64]| {
                        calls.fetch_add(1, Relaxed);
                        let each = postgres::each(tx, ids, async |tx, _| {
                            sqlx::raw_sql(ends).execute(&mut **tx).await?;
                            if fails {
                                Err("it is bad".into())
                            } else {
                                Ok(())
                            }
                        });
                        each.await
                    };
                    Ok(items.write_each(write).await?)
                };
                let done = Job::new("job", 10 * n + i64::from(fails))
                    .run(&store, work)
                    .await;
                let text = format!("`{ends}`, fails: {fails}");
                let error = done.expect_err(&text);
                assert_eq!(error.kind(), ErrorKind::Misuse, "{text}: {error:?}");
                assert_eq!(calls.into_inner(), 1, "{text}");
            }
        }
    });
}

/// The pool may have ten connections, and the job may work in one transaction only. The function reads over the pool meanwhile.
#[test]
fn r15_the_functions_work_in_no_more_transactions_than_set() {
    run(database(), async |db: &Postgres| {
        for most in [1, 3] {
            let store = db.store(PgPoolOptions::new().max_connections(10));
            let store = store.max_transactions(most);
            let (now, highest) = (AtomicI64::new(0), AtomicI64::new(0));
            let work = async |cx: Cx<PgTx>| {
                let parts = cx.step("step").parts(async || Ok((0..6).collect()));
                let each = async |part: Part<PgTx>, _: i64| {
                    let work = async |_: &mut PgTx| {
                        highest.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                        sqlx::query("select pg_sleep(0.05)")
                            .execute(store.pool())
                            .await?;
                        now.fetch_sub(1, Relaxed);
                        Ok(())
                    };
                    Ok(part.tx(work).await?)
                };
                parts.each(6, each).await?;
                Ok(())
            };
            let done = Job::new("job", most).run(&store, work).await;
            let _ = done.expect("the database is healthy");
            assert_eq!(highest.into_inner(), most as i64);
        }
    });
}

/// The short way to a store, and what it says if there is nothing at the address.
#[test]
fn a_store_is_made_from_an_address() {
    run(database(), async |db: &Postgres| {
        let address = std::env::var("BATCHWRIGHT_PG").expect("there is a server");
        let (server, _) = address.rsplit_once('/').expect("it names a database");
        let store = Pg::connect(&format!("{server}/{}", db.name)).await;
        let store = store.expect("the server is there");
        store.prepare().await.expect("the tables are there");
        let found: i64 = sqlx::query_scalar("select count(*) from rows")
            .fetch_one(store.pool())
            .await
            .expect("the pool works");
        assert_eq!(found, 0);
        let refused = Pg::connect("postgres://postgres@127.0.0.1:1/nothing").await;
        let refused = refused.expect_err("there is no server");
        assert_eq!(refused.kind(), ErrorKind::Unavailable, "{refused:?}");
        // This server answers, and it will say the same the next time.
        let unknown = Pg::connect(&format!("{server}/nothing of the kind")).await;
        let unknown = unknown.expect_err("there is no such database");
        assert_eq!(unknown.kind(), ErrorKind::Database, "{unknown:?}");
    });
}

/// The server refuses connections, and the pool only says that it has none. The error has to say why.
#[test]
fn r31_an_error_says_that_the_server_refuses_connections() {
    run(database(), async |db: &Postgres| {
        let nobody = db.options.clone().port(1);
        let pool = PgPoolOptions::new().acquire_timeout(SHORT);
        let store = Pg::new(pool.connect_lazy_with(nobody));
        let work = async |_: Cx<PgTx>| Ok(());
        let error = Job::new("job", 1).patience(SHORT).run(&store, work).await;
        let error = format!("{:?}", error.expect_err("there is no server"));
        assert!(error.contains("refused"), "{error}");
    });
}

/// A script of `pg_dump` sets the `search_path` for the whole session. The next functions get the same connection, and have to
/// find their tables. So does `prepare`.
#[test]
fn r20_what_a_function_sets_for_the_session_does_not_reach_the_next_one() {
    run(database(), async |db: &Postgres| {
        let store = db.store(PgPoolOptions::new().max_connections(1));
        for (key, script) in [
            (1, "select pg_catalog.set_config('search_path', '', false)"),
            (2, "set session_replication_role = replica"),
            (3, "set default_transaction_read_only = on"),
        ] {
            let first = async |cx: Cx<PgTx>| {
                let work = async |tx: &mut PgTx| {
                    sqlx::raw_sql(script).execute(&mut **tx).await?;
                    Ok(())
                };
                Ok(cx.step("script").tx(work).await?)
            };
            let done = Job::new("first", key).run(&store, first).await;
            let _ = done.expect(script);
            store.prepare().await.expect(script);
            let second = async |cx: Cx<PgTx>| {
                let work = async |tx: &mut PgTx| {
                    db.put(tx, key).await?;
                    let role = "select current_setting('session_replication_role')";
                    Ok(sqlx::query_scalar(role).fetch_one(&mut **tx).await?)
                };
                Ok(cx.step("row").tx(work).await?)
            };
            let done = Job::new("second", key).run(&store, second).await;
            let role: String = done.expect(script).value;
            assert_eq!(role, "origin", "{script}");
        }
        assert_eq!(db.rows().await, [1, 2, 3]);
    });
}

/// The role has a time limit for each statement. Somebody locks a table of the engine for longer than that, which passes. A
/// statement of the job that is too slow does not, so its function is called once.
#[test]
fn r19_a_time_limit_for_statements_ends_no_start_that_only_waits() {
    run(database(), async |db: &Postgres| {
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set statement_timeout = 200");
                set.execute(connection).await.map(drop)
            })
        });
        let store = db.store(options);
        for (key, table) in [(1, "part"), (2, "lease"), (3, "run")] {
            let work = async |cx: Cx<PgTx>| {
                let numbers = |after: Option<i64>| async move {
                    let first = after.unwrap_or(0) + 1;
                    Ok((first..=30).collect::<Vec<_>>())
                };
                let load = cx.step("load").read(pages("id", numbers, |n| *n)).chunks(1);
                let write = async |tx: &mut PgTx, rows: &[i64]| {
                    db.put(tx, 100 * key + rows[0]).await?;
                    sqlx::raw_sql("select pg_sleep(0.01)")
                        .execute(&mut **tx)
                        .await?;
                    Ok(())
                };
                load.write(write).await?;
                Ok(())
            };
            let lock = async {
                sleep(SHORT).await;
                let sql = format!(
                    "begin; lock table batchwright_{table} in access exclusive mode; select pg_sleep(0.8); commit"
                );
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&db.pool).await
            };
            let (done, locked) = tokio::join!(Job::new("job", key).run(&store, work), lock);
            locked.expect(table);
            let _ = done.expect(table);
        }
        assert_eq!(db.rows().await.len(), 90);

        let calls = AtomicI64::new(0);
        let slow = async |cx: Cx<PgTx>| {
            let work = async |tx: &mut PgTx| {
                calls.fetch_add(1, Relaxed);
                sqlx::raw_sql("select pg_sleep(1)")
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            Ok(cx.step("slow").tx(work).await?)
        };
        let error = Job::new("slow", 1).run(&store, slow).await;
        let error = error.expect_err("its statement takes too long");
        assert_eq!(
            (error.kind(), calls.load(Relaxed)),
            (ErrorKind::Function, 1),
            "{error:?}"
        );
    });
}

/// The same while the store does not know the tables yet, which is the first thing it asks for. If somebody has a table for longer
/// than a start tries again, the error is one of the database, although the function has done its work.
#[test]
fn r19_a_time_limit_for_statements_is_nothing_that_the_job_has_done() {
    run(database(), async |db: &Postgres| {
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set statement_timeout = 100");
                set.execute(connection).await.map(drop)
            })
        });
        for (key, table, secs) in [(1, "version", 0.8), (2, "version", 3.0), (3, "part", 3.0)] {
            let (store, calls) = (db.store(options.clone()), AtomicI64::new(0));
            let is_at_work = Notify::new();
            let locks = async |secs: f64| {
                let sql = format!(
                    "begin; lock table batchwright_{table} in access exclusive mode; select pg_sleep({secs}); commit"
                );
                sqlx::raw_sql(AssertSqlSafe(sql)).execute(&db.pool).await
            };
            let work = async |cx: Cx<PgTx>| {
                let work = async |tx: &mut PgTx| {
                    calls.fetch_add(1, Relaxed);
                    is_at_work.notify_one();
                    db.put(tx, key).await?;
                    sleep(3 * SHORT).await;
                    Ok(())
                };
                Ok(cx.step("step").tx(work).await?)
            };
            let is_at_the_end = table == "part";
            let start = async {
                if !is_at_the_end {
                    sleep(2 * SHORT).await;
                }
                let job = Job::new("job", key).patience(12 * SHORT);
                job.run(&store, work).await
            };
            let lock = async {
                if is_at_the_end {
                    is_at_work.notified().await;
                }
                locks(secs).await
            };
            let (done, locked) = tokio::join!(start, lock);
            locked.expect(table);
            let kind = done.as_ref().err().map(Error::kind);
            let expected = (secs > 1.0).then_some(ErrorKind::Unavailable);
            assert_eq!(kind, expected, "{table} for {secs} s: {done:?}");
            let says_why = format!("{done:?}").contains("statement timeout");
            assert_eq!(says_why, kind.is_some(), "{done:?}");
            assert_eq!(calls.load(Relaxed) > 0, key != 2, "{table} for {secs} s");
        }
        assert_eq!(db.rows().await, [1]);
    });
}

/// A function runs another job, whose last try is over while somebody still has a table. The function has more time than that job.
#[test]
fn r19_what_another_job_has_given_up_can_work_the_next_time() {
    run(database(), async |db: &Postgres| {
        let options = PgPoolOptions::new().after_connect(|connection, _| {
            Box::pin(async move {
                let set = sqlx::raw_sql("set statement_timeout = 100");
                set.execute(connection).await.map(drop)
            })
        });
        let (outer, inner) = (db.process().await, db.store(options));
        let (tries, is_at_work) = (AtomicI64::new(0), Notify::new());
        let work = async |cx: Cx<PgTx>| {
            let run_another = async |_| {
                tries.fetch_add(1, Relaxed);
                let work = async |cx: Cx<PgTx>| {
                    let work = async |tx: &mut PgTx| {
                        db.put(tx, 1).await?;
                        is_at_work.notify_one();
                        sleep(2 * SHORT).await;
                        Ok(())
                    };
                    Ok(cx.step("step").tx(work).await?)
                };
                let job = Job::new("inner", 1).patience(3 * SHORT);
                Ok(job.run(&inner, work).await.map(drop)?)
            };
            Ok(cx.step("step").run(run_another).await?)
        };
        let lock = async {
            is_at_work.notified().await;
            let sql = "begin; lock table batchwright_part in access exclusive mode; \
                       select pg_sleep(1.5); commit";
            sqlx::raw_sql(sql).execute(&db.pool).await
        };
        let job = Job::new("outer", 1).patience(100 * SHORT);
        let (done, locked) = tokio::join!(job.run(&outer, work), lock);
        locked.expect("it was not locked");
        let _ = done.expect("the function was not called again");
        assert!(tries.load(Relaxed) > 1, "the first try was good enough");
        assert_eq!(db.rows().await, [1]);
    });
}

/// Above `read committed` a function sees everything as it was when its transaction began, also whose part it is. If the next owner
/// has written what is in its way, no item is to blame.
#[test]
fn r21_check_notices_another_owner_whatever_the_isolation_level() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let claim = own(&store).await;
        for level in ["read committed", "repeatable read", "serializable"] {
            for is_taken in [false, true] {
                let mut tx = store.begin(&claim).await.expect("no transaction");
                let choose = format!(
                    "set transaction isolation level {level}; select from batchwright_lease"
                );
                let chosen = sqlx::raw_sql(AssertSqlSafe(choose)).execute(&mut *tx);
                chosen.await.expect(level);
                let give = "update batchwright_lease set owner = $2 where owner = $1";
                let give = async |from: i64, to: i64| {
                    let give = sqlx::query(give).bind(from).bind(to);
                    give.execute(&db.pool).await.expect("it is not given away")
                };
                if is_taken {
                    give(claim.owner, 1000).await;
                }
                let checked = store.check(&mut tx, &claim).await;
                assert_eq!(
                    matches!(checked, Err(CommitError::NotOwner)),
                    is_taken,
                    "{level}: {checked:?}"
                );
                assert_eq!(checked.is_ok(), !is_taken, "{level}: {checked:?}");
                store.rollback(tx).await;
                give(1000, claim.owner).await;
            }
        }
    });
}

/// Each account comes several times in every statement. Each change is written, the last one at the end.
#[test]
fn r21_the_last_change_counts_if_a_row_comes_twice_in_an_upsert() {
    run(database(), async |db: &Postgres| {
        db.run("create table account (id bigint primary key, balance bigint not null)")
            .await;
        let store = db.process().await;
        let work = async |cx: Cx<PgTx>| {
            let changes = |after: Option<i64>| async move {
                let first = after.map_or(0, |n| n + 1);
                Ok((first..1000).collect::<Vec<_>>())
            };
            let load = cx
                .step("load")
                .read(pages("id", changes, |n| *n))
                .chunks(250);
            let write = async |tx: &mut PgTx, changes: &[i64]| {
                let (ids, balances): (Vec<_>, Vec<_>) =
                    changes.iter().map(|n| (n * 7 % 101, *n)).unzip();
                let sql = "insert into account select * from unnest($1::bigint[], $2::bigint[])
                    on conflict (id) do update set balance = excluded.balance";
                sqlx::query(sql)
                    .bind(ids)
                    .bind(balances)
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            Ok(load.max_rejects(10).write(write).await?)
        };
        let done = Job::new("job", 1).run(&store, work).await;
        let counts = done.expect("the job failed").value;
        assert_eq!((counts.written, counts.rejected), (1000, 0));
        let sql = "select id, balance from account order by id";
        let read = sqlx::query_as(sql).fetch_all(&db.pool).await;
        let read: Vec<(i64, i64)> = read.expect("no answer");
        let last: BTreeMap<i64, i64> = (0..1000).map(|n| (n * 7 % 101, n)).collect();
        assert_eq!(read, last.into_iter().collect::<Vec<_>>());
    });
}

/// Somebody deletes the old run with the same key at this moment. The start that wants to be alone waits for that, and then there is
/// no such run any more. So it begins a new one, as it would a moment later.
#[test]
fn r33_a_start_can_meet_the_moment_in_which_its_old_run_is_deleted() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let job = || Job::new("job", 1).alone();
        let done = job().run(&store, async |_| Ok(1)).await;
        let _ = done.expect("the first run");
        // What `delete` does, which takes long if the run has many parts.
        let mut delete = db.pool.begin().await.expect("no transaction");
        let deleted = sqlx::query("delete from batchwright_run where ended_at < clock_timestamp()");
        deleted.execute(&mut *delete).await.expect("no run");
        let next = job().run(&store, async |_| Ok(2));
        let ends = async {
            sleep(Duration::from_millis(300)).await;
            delete.commit().await.expect("it is deleted");
        };
        let (next, ()) = tokio::join!(next, ends);
        let next = next.expect("the next run");
        assert_eq!((next.value, next.already_completed), (2, false));
    });
}

/// Somebody deletes the old run after the start has found it, and before it has heard what was done in it. So this one begins a new run as
/// well.
#[test]
fn r33_a_run_can_be_deleted_before_a_start_hears_what_was_done_in_it() {
    run(database(), async |db: &Postgres| {
        let store = db.process().await;
        let done = Job::new("job", 1).run(&store, async |_| Ok(1)).await;
        let _ = done.expect("the first run");
        // Until this is over everybody finds the run, but nobody can ask what was set aside in it.
        let mut delete = db.pool.begin().await.expect("no transaction");
        let lock = sqlx::query("lock table batchwright_reject in access exclusive mode");
        lock.execute(&mut *delete).await.expect("it is not locked");
        let ends = async {
            sleep(Duration::from_millis(300)).await;
            let deleted = sqlx::query("delete from batchwright_run");
            deleted.execute(&mut *delete).await.expect("no run");
            delete.commit().await.expect("it is deleted");
        };
        let next = Job::new("job", 1).run(&store, async |_| Ok(2));
        let (next, ()) = tokio::join!(next, ends);
        let next = next.expect("the next run");
        assert_eq!((next.value, next.already_completed), (2, false));
    });
}
