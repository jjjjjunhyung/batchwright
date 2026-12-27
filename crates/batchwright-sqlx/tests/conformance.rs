//! The checks of `batchwright_testkit::conformance` on PostgreSQL, and what an error of it means.
//!
//! `BATCHWRIGHT_PG` is the address of a server on which the tests make databases of their own.

use batchwright::store::{Cause, Store};
use batchwright::{ErrorKind, Result};
use batchwright_sqlx::{Pg, PgTx, pool_options};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, Line, Remote, assert_causes, assert_seen_through, new_name, run, server,
};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use std::any::Any;
use std::time::Duration;
use tokio::time::{sleep, timeout};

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

    fn line(&self) -> (PgPool, Line) {
        let (host, port) = (self.options.get_host(), self.options.get_port());
        let line = Line::new(host, port, "COMMIT");
        let options = self.options.clone().host("127.0.0.1").port(line.port);
        let pool = PgPoolOptions::new().acquire_timeout(Duration::from_secs(5));
        (pool.connect_lazy_with(options), line)
    }

    /// With one connection, which goes over the line.
    fn pool_of_our_own(&self) -> (PgPool, Line) {
        let (pool, line) = self.line();
        let one = pool_options().max_connections(1);
        let options = (*pool.connect_options()).clone();
        (one.connect_lazy_with(options), line)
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
        let (pool, line) = self.line();
        (Pg::new(pool), line)
    }

    async fn busy(&self) -> (Pg, Box<dyn Any>) {
        let pool = PgPoolOptions::new().max_connections(2);
        let pool = pool.connect_lazy_with(self.options.clone());
        let used = [pool.acquire().await, pool.acquire().await];
        let used = used.map(|connection| connection.expect("no connection"));
        (Pg::new(pool), Box::new(used))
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

    let (pool, line) = db.line();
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

/// How long a call may take that meets one silent connection. The pool of sqlx allows half a minute.
const SOON: Duration = Duration::from_secs(9);

/// A server has vanished, and another one is in its place. The next call finds a connection to the old one in
/// the pool.
#[test]
fn r15_a_call_does_not_wait_long_for_a_connection_that_went_silent() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.pool_of_our_own();
        let store = Pg::new(pool.clone());
        let found = store.unfinished(1, "", &[]).await;
        found.expect("no answer");
        while pool.num_idle() == 0 {
            sleep(Duration::from_millis(5)).await;
        }
        line.silence();
        let found = timeout(SOON, store.unfinished(1, "", &[])).await;
        let found = found.expect("the call waits for a server that is not there");
        found.expect("no answer");
    });
}

/// The same, but the connection was in use at that moment. When it comes back, its place in the pool is free soon.
#[test]
fn r15_a_connection_that_went_silent_does_not_keep_its_place() {
    run(database(), async |db: &Postgres| {
        let (pool, line) = db.pool_of_our_own();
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
