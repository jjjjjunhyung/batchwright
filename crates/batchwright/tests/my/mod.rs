//! A database of its own on a server of MySQL or MariaDB, for each test.
//!
//! `BATCHWRIGHT_MYSQL` and `BATCHWRIGHT_MARIADB` are the addresses of servers on which the tests make databases of their own, such as
//! `mysql://root@127.0.0.1:3306/mysql`. Without one of them its tests are skipped.

#![allow(dead_code)] // Not every test file needs all of it.

use batchwright::mysql::{Mysql, MysqlTx, SCHEMA};
use batchwright::{Error, Result};
use batchwright_testkit::conformance::{Database, Line, Remote, new_name, server};
use serde_json::{Value, json};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlRow, MySqlSslMode};
use sqlx::{AssertSqlSafe, Column, MySqlConnection, MySqlPool, Row, TypeInfo};
use std::any::Any;
use std::time::Duration;
use tokio::time::sleep;

pub const MINUTE: Duration = Duration::from_secs(60);
pub const SECOND: Duration = Duration::from_secs(1);
pub const SHORT: Duration = Duration::from_millis(100);

pub struct My {
    server: MySqlPool,
    pub name: String,
    pub options: MySqlConnectOptions,
    pub pool: MySqlPool,
    /// The two servers do not agree in everything.
    pub is_maria: bool,
}

pub async fn mysql() -> Option<My> {
    My::new("BATCHWRIGHT_MYSQL").await
}

pub async fn mariadb() -> Option<My> {
    My::new("BATCHWRIGHT_MARIADB").await
}

/// Makes a test of each of these checks on both servers.
#[macro_export]
macro_rules! on_both {
    ($($check:ident)*) => {
        $crate::on_both! { @ on_mysql $crate::my::mysql: $($check)* }
        $crate::on_both! { @ on_mariadb $crate::my::mariadb: $($check)* }
    };
    (@ $name:ident $database:path: $($check:ident)*) => {
        mod $name {
            $(
                #[test]
                fn $check() {
                    let limit = std::time::Duration::from_secs(100);
                    batchwright_testkit::conformance::run_for(limit, $database(), async |db: &$crate::my::My| {
                        $crate::$check(db).await
                    });
                }
            )*
        }
    };
}

impl My {
    async fn new(variable: &str) -> Option<My> {
        let options: MySqlConnectOptions = server(variable)?.parse().expect("not an address");
        // If another crate turns TLS on, the driver would ask the server for it, and nobody could read what goes over a `Line`.
        let options = options.ssl_mode(MySqlSslMode::Disabled);
        let few = MySqlPoolOptions::new().max_connections(1);
        let server = few.connect_with(options.clone()).await.expect("no server");
        let name = new_name();
        let create = AssertSqlSafe(format!("create database {name}"));
        let created = sqlx::query(create).execute(&server).await;
        created.expect("no database");
        let options = options.database(&name);
        let pool = MySqlPool::connect_lazy_with(options.clone());
        let version: String = sqlx::query_scalar("select version()")
            .fetch_one(&server)
            .await
            .expect("no version");
        let database = My {
            server,
            name,
            options,
            pool,
            is_maria: version.contains("MariaDB"),
        };
        let prepared = Mysql::new(database.pool.clone()).prepare().await;
        prepared.expect("the tables cannot be made");
        database
            .run("create table `rows` (id bigint primary key) engine = innodb")
            .await;
        Some(database)
    }

    pub async fn run(&self, sql: impl Into<String>) {
        let sql = sql.into();
        let done = sqlx::raw_sql(AssertSqlSafe(sql.clone())).execute(&self.pool);
        done.await.unwrap_or_else(|e| panic!("{e}: {sql}"));
    }

    /// The first value of an answer.
    pub async fn ask(&self, sql: impl Into<String>) -> i64 {
        let sql = sql.into();
        let found = sqlx::query_scalar(AssertSqlSafe(sql.clone())).fetch_one(&self.pool);
        found.await.unwrap_or_else(|e| panic!("{e}: {sql}"))
    }

    /// The error of a statement that fails, on a connection that nobody uses after that.
    pub async fn error(&self, sql: impl Into<String>) -> sqlx::Error {
        let sql = sql.into();
        let mut connection = self.connect().await;
        let done = sqlx::raw_sql(AssertSqlSafe(sql.clone())).execute(&mut connection);
        done.await.expect_err(&sql)
    }

    /// A connection with something done in it.
    pub async fn begin(&self, sql: impl Into<String>) -> MySqlConnection {
        let sql = sql.into();
        let mut connection = self.connect().await;
        let done = sqlx::raw_sql(AssertSqlSafe(sql.clone())).execute(&mut connection);
        done.await.unwrap_or_else(|e| panic!("{e}: {sql}"));
        connection
    }

    pub async fn connect(&self) -> MySqlConnection {
        // The pool tries again while the server has no connection to spare.
        let connection = self.pool.acquire().await;
        connection.expect("no connection").detach()
    }

    /// The sessions in this database that wait for something: they have been at the same statement for a while. What the server says about
    /// transactions is no help, because it is not looked up again as long as somebody asks for it several times a second.
    pub async fn waiting(&self) -> Vec<i64> {
        let sql = "select cast(id as signed), cast(info as char) from information_schema.processlist
            where db = database() and id <> connection_id() and command <> 'Sleep' and info is not null";
        let look = async || -> Vec<(i64, String)> {
            let busy = sqlx::query_as(sql).fetch_all(&self.pool);
            busy.await.expect(sql)
        };
        let before = look().await;
        sleep(Duration::from_millis(150)).await;
        let now = look().await.into_iter();
        now.filter(|busy| before.contains(busy))
            .map(|(id, _)| id)
            .collect()
    }

    /// Waits until there is another one than these.
    pub async fn another_waits(&self, before: &[i64]) {
        while self.waiting().await.iter().all(|id| before.contains(id)) {}
    }

    /// Ends all sessions in this database but those of our own pool.
    pub async fn end_sessions(&self) {
        let sql = "select cast(id as signed) from information_schema.processlist where db = database() and id <> connection_id()";
        let sessions: Vec<i64> = sqlx::query_scalar(sql)
            .fetch_all(&self.pool)
            .await
            .expect(sql);
        for session in sessions {
            // It can have ended by itself since.
            let kill = AssertSqlSafe(format!("kill connection {session}"));
            let _ = sqlx::raw_sql(kill).execute(&self.server).await;
        }
    }

    /// The rows of one of our tables, as `docs/tables.md` has them.
    async fn rows_like(&self, name: &str, like: &str) -> Vec<Value> {
        let sql = format!("select * from batchwright_{name} {like}");
        let rows = sqlx::raw_sql(AssertSqlSafe(sql)).fetch_all(&self.pool);
        rows.await.expect("no table").iter().map(as_json).collect()
    }

    /// Connections that go over a line.
    pub fn line(&self, pool: MySqlPoolOptions) -> (MySqlPool, Line) {
        self.line_of(pool, "COMMIT")
    }

    /// The same, where requests with this word can be held up.
    pub fn line_of(&self, pool: MySqlPoolOptions, word: &'static str) -> (MySqlPool, Line) {
        let (host, port) = (self.options.get_host(), self.options.get_port());
        let line = Line::new(host, port, word);
        let options = self.options.clone().host("127.0.0.1").port(line.port);
        (pool.connect_lazy_with(options), line)
    }

    pub fn store(&self, pool: MySqlPoolOptions) -> Mysql {
        Mysql::new(pool.connect_lazy_with(self.options.clone()))
    }

    /// The name of a user for this database. It can have 32 characters.
    pub fn user(&self) -> &str {
        &self.name[self.name.len().saturating_sub(30)..]
    }

    /// Lets somebody in who owns nothing and may do only this. `{user}` stands for the name.
    pub async fn role(&self, rights: &str) -> MySqlConnectOptions {
        let user = self.user();
        self.run(format!(
            "create user {user}; {}",
            rights.replace("{user}", user)
        ))
        .await;
        self.options.clone().username(user)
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
        self.store(MySqlPoolOptions::new())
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
        if let Some(version) = version {
            let set = format!("update batchwright_version set version = {version}");
            return self.run(set).await;
        }
        let tables = [
            "work", "mark", "reject", "lease", "part", "step", "start", "run", "version",
        ];
        let tables = tables
            .map(|table| format!("batchwright_{table}"))
            .join(", ");
        self.run(format!("drop table if exists {tables}")).await;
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
        let last = "create table if not exists batchwright_reject";
        let (some, _) = SCHEMA.split_once(last).expect("there is such a table");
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
        let (name, user) = (&self.name, self.user());
        let drop = format!("drop database {name}; drop user if exists {user}");
        let dropped = sqlx::raw_sql(AssertSqlSafe(drop)).execute(&self.server);
        dropped
            .await
            .expect("the database or its user cannot be removed");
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
        for _ in 0..4 {
            parts.push(begin(&store, MINUTE).await);
        }
        (store, Box::new((used, parts)))
    }
}

/// A transaction as the engine begins it for a function. Nobody looks at the part before the commit.
pub async fn begin(store: &Mysql, lease: Duration) -> MysqlTx {
    use batchwright::store::{Claim, StepId, Store};
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
    // Each owner has one transaction at a time.
    static OWNERS: AtomicI64 = AtomicI64::new(1 << 40);
    let at = StepId {
        run: 1,
        step: "step".into(),
    };
    let claim = Claim {
        lease,
        ..Claim::new(at, 0, OWNERS.fetch_add(1, Relaxed))
    };
    store.begin(&claim).await.expect("no transaction")
}
