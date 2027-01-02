//! The checks of `batchwright_testkit::conformance` on MySQL and MariaDB, and what an error of them means.
//!
//! `BATCHWRIGHT_MYSQL` and `BATCHWRIGHT_MARIADB` are the addresses of servers on which the tests make databases of their own. Without one of
//! them its tests are skipped.

use batchwright::mysql::{Mysql, MysqlTx, SCHEMA};
use batchwright::store::{Claim, StepId, Store};
use batchwright::{Error, Result};

use batchwright_testkit::conformance::{Database, Line, Remote, new_name, server};
use serde_json::{Value, json};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlRow};
use sqlx::{AssertSqlSafe, Column, MySqlPool, Row, TypeInfo};
use std::any::Any;
use std::time::Duration;

/// A database of its own on the server.
struct My {
    server: MySqlPool,
    name: String,
    options: MySqlConnectOptions,
    pool: MySqlPool,
}

async fn mysql() -> Option<My> {
    My::new("BATCHWRIGHT_MYSQL").await
}

async fn mariadb() -> Option<My> {
    My::new("BATCHWRIGHT_MARIADB").await
}

impl My {
    async fn new(variable: &str) -> Option<My> {
        let options: MySqlConnectOptions = server(variable)?.parse().expect("not an address");
        let few = MySqlPoolOptions::new().max_connections(1);
        let server = few.connect_with(options.clone()).await.expect("no server");
        let name = new_name();
        let create = AssertSqlSafe(format!("create database {name}"));
        let created = sqlx::query(create).execute(&server).await;
        created.expect("no database");
        let options = options.database(&name);
        let pool = MySqlPool::connect_lazy_with(options.clone());
        let database = My {
            server,
            name,
            options,
            pool,
        };
        let prepared = Mysql::new(database.pool.clone()).prepare().await;
        prepared.expect("the tables cannot be made");
        database
            .run("create table `rows` (id bigint primary key) engine = innodb")
            .await;
        Some(database)
    }

    /// The name of a user for this database. It can have 32 characters.
    fn user(&self) -> &str {
        &self.name[self.name.len().saturating_sub(30)..]
    }

    async fn run(&self, sql: impl Into<String>) {
        let sql = sql.into();
        let done = sqlx::raw_sql(AssertSqlSafe(sql.clone())).execute(&self.pool);
        done.await.unwrap_or_else(|e| panic!("{e}: {sql}"));
    }

    /// The rows of one of our tables, as `docs/tables.md` has them.
    async fn rows_like(&self, name: &str, like: &str) -> Vec<Value> {
        let sql = format!("select * from batchwright_{name} {like}");
        let rows = sqlx::raw_sql(AssertSqlSafe(sql)).fetch_all(&self.pool);
        rows.await.expect("no table").iter().map(as_json).collect()
    }

    /// Connections that go over a line.
    fn line(&self, pool: MySqlPoolOptions) -> (MySqlPool, Line) {
        self.line_of(pool, "COMMIT")
    }

    /// The same, where requests with this word can be held up.
    fn line_of(&self, pool: MySqlPoolOptions, word: &'static str) -> (MySqlPool, Line) {
        let (host, port) = (self.options.get_host(), self.options.get_port());
        let line = Line::new(host, port, word);
        let options = self.options.clone().host("127.0.0.1").port(line.port);
        (pool.connect_lazy_with(options), line)
    }
}

/// A row with the names of its columns. All values of such a message are texts.
fn as_json(row: &MySqlRow) -> Value {
    let columns = row.columns().iter().map(|column| {
        let text: Option<String> = row.try_get_unchecked(column.ordinal()).expect("no text");
        let value = text.map(|text| match column.type_info().name() {
            "BOOLEAN" => json!(text != "0"),
            "BIGINT" | "INT" => json!(text.parse::<i64>().expect("no number")),
            _ => json!(text),
        });
        (column.name().to_owned(), value.unwrap_or(Value::Null))
    });
    Value::Object(columns.collect())
}

impl Database for My {
    type Store = Mysql;

    async fn process(&self) -> Mysql {
        Mysql::new(MySqlPool::connect_lazy_with(self.options.clone()))
    }

    async fn put(&self, tx: &mut MysqlTx, row: i64) -> Result<()> {
        let insert = sqlx::query("insert into `rows` values (?)").bind(row);
        insert.execute(&mut **tx).await?;
        Ok(())
    }

    /// Everything is checked at once.
    async fn put_late(&self, _: &mut MysqlTx) -> Result<bool> {
        Ok(false)
    }

    async fn end(&self, tx: &mut MysqlTx, commit: bool) {
        let end = if commit { "commit" } else { "rollback" };
        sqlx::raw_sql(end).execute(&mut **tx).await.expect(end);
    }

    async fn rows(&self) -> Vec<i64> {
        let rows = sqlx::query_scalar("select id from `rows` order by id");
        rows.fetch_all(&self.pool).await.expect("no rows")
    }

    async fn rows_between(&self, first: i64, last: i64) -> Vec<i64> {
        let rows = "select id from `rows` where id >= ? and id < ? order by id";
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
        match version {
            Some(version) => {
                self.run(format!(
                    "update batchwright_version set version = {version}"
                ))
                .await;
            }
            None => {
                let tables = [
                    "work", "mark", "reject", "lease", "part", "step", "start", "run", "version",
                ];
                let tables = tables
                    .map(|table| format!("batchwright_{table}"))
                    .join(", ");
                self.run(format!("drop table if exists {tables}")).await;
            }
        }
    }

    async fn set_additions(&self, additions: i32) {
        self.run(format!(
            "update batchwright_version set additions = {additions}"
        ))
        .await;
    }

    /// There was no 0.1.0 for this database. This is what is left if `prepare` was cut off in the middle, which is the one way in which
    /// something can be missing.
    async fn make_older(&self) {
        self.set_version(None).await;
        let (some, _) = SCHEMA
            .split_once("create table if not exists batchwright_reject")
            .expect("there is such a table");
        self.run(some).await;
    }

    async fn prepare(store: &Mysql) -> Result<(), Error> {
        store.prepare().await
    }

    async fn set_state(&self, run: i64, state: &'static str) {
        self.run(format!(
            "alter table batchwright_run drop constraint batchwright_run_state;
             update batchwright_run set state = '{state}' where run = {run}"
        ))
        .await;
    }

    async fn forget_totals(&self, run: i64) {
        self.run(format!(
            "update batchwright_run set `read` = null, written = null, rejected = null, in_doubt = null, left_out = null
             where run = {run}"
        ))
        .await;
    }

    fn an_error_ends_the_transaction(&self) -> bool {
        false
    }

    async fn remove(self) {
        self.pool.close().await;
        let drop = format!(
            "drop database {}; drop user if exists {}",
            self.name,
            self.user()
        );
        let dropped = sqlx::raw_sql(AssertSqlSafe(drop))
            .execute(&self.server)
            .await;
        dropped.expect("the database or its user cannot be removed");
    }
}

impl Remote for My {
    async fn remote(&self) -> (Mysql, Line) {
        let pool = MySqlPoolOptions::new().acquire_timeout(Duration::from_secs(5));
        let (pool, line) = self.line(pool);
        (Mysql::new(pool), line)
    }

    /// The functions of the job have both connections of the pool, and all four that the engine may have next to that of
    /// the heartbeat.
    async fn busy(&self) -> (Mysql, Box<dyn Any>) {
        let pool = MySqlPoolOptions::new().max_connections(2);
        let pool = pool.connect_lazy_with(self.options.clone());
        let used = [pool.acquire().await, pool.acquire().await];
        let used = used.map(|connection| connection.expect("no connection"));
        let store = Mysql::new(pool);
        let mut parts = vec![];
        for owner in 1..=4 {
            parts.push(begin(&store, owner, MINUTE).await);
        }
        (store, Box::new((used, parts)))
    }
}

mod on_mysql {
    batchwright_testkit::conformance!(super::mysql);
}

mod on_mariadb {
    batchwright_testkit::conformance!(super::mariadb);
}

const MINUTE: Duration = Duration::from_secs(60);

/// A transaction as the engine begins it for a function. Nobody looks at the part before the commit.
async fn begin(store: &Mysql, owner: i64, lease: Duration) -> MysqlTx {
    let at = StepId {
        run: 1,
        step: "step".into(),
    };
    let claim = Claim {
        lease,
        ..Claim::new(at, 0, owner)
    };
    store.begin(&claim).await.expect("no transaction")
}
