//! What the tests of the examples have in common: a database for each of them, and a program that is killed in the middle.

use batchwright::postgres::Pg;
use batchwright::store::Store;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions, PgPool};
use std::process::{Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};

/// A server for the tests, as `compose.yml` starts it unless the variable says something else.
pub fn server(variable: &str, usual: &str) -> String {
    std::env::var(variable).unwrap_or_else(|_| usual.into())
}

/// A name that nobody has had.
pub fn new_name(what: &str) -> String {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    format!("{what}_{}_{}", now.as_micros(), NEXT.fetch_add(1, Relaxed))
}

/// A database that only one test has. It stays there if the test fails.
pub struct Db {
    pub url: String,
    pub pool: PgPool,
    name: String,
    server: PgPool,
}

impl Db {
    /// With these tables.
    pub async fn new(tables: &str) -> Db {
        let address = server(
            "BATCHWRIGHT_PG",
            "postgres://postgres:batch@127.0.0.1/postgres",
        );
        let options: PgConnectOptions = address.parse().unwrap();
        let (name, few) = (new_name("example"), PgPoolOptions::new().max_connections(2));
        let server = few
            .clone()
            .connect_with(options.clone())
            .await
            .expect("there is no PostgreSQL, see compose.yml");
        let create = AssertSqlSafe(format!("create database {name}"));
        sqlx::query(create).execute(&server).await.unwrap();
        let options = options.database(&name);
        let db = Db {
            url: options.to_url_lossy().into(),
            pool: few.connect_lazy_with(options),
            name,
            server,
        };
        db.run(tables).await;
        db
    }

    pub async fn run(&self, sql: &str) {
        let done = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&self.pool).await;
        done.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// The number that a query returns.
    pub async fn number(&self, sql: &str) -> i64 {
        let number = sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(&self.pool)
            .await;
        number.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// The address for somebody who may only do what was granted to them. The password is the same as the name.
    pub async fn url_for(&self, role: &str) -> String {
        // Roles belong to the server, so another test can have made it.
        let make = AssertSqlSafe(format!("create role {role} login password '{role}'"));
        let _ = sqlx::query(make).execute(&self.server).await;
        let options: PgConnectOptions = self.url.parse().unwrap();
        options.username(role).password(role).to_url_lossy().into()
    }

    /// Gives a run up, as somebody does who has looked at it.
    pub async fn give_up(&self, job: &str, key: &str) {
        let store = Pg::connect(&self.url).await.unwrap();
        store.abandon(job, key).await.unwrap();
    }

    pub async fn remove(self) {
        self.pool.close().await;
        let drop = AssertSqlSafe(format!("drop database {} with (force)", self.name));
        sqlx::query(drop).execute(&self.server).await.unwrap();
    }
}

/// How a program has ended.
#[derive(Debug)]
pub struct Ended {
    /// Nothing if it was killed.
    pub code: Option<i32>,
    /// What it has written, also its log.
    pub text: String,
}

impl Ended {
    #[track_caller]
    pub fn with(self, code: i32) -> String {
        assert_eq!(self.code, Some(code), "{}", self.text);
        self.text
    }
}

/// Longer than any of it takes, also after a kill, when the next start waits for half a minute.
const LIMIT: Duration = Duration::from_secs(120);

fn start(program: &mut Command) -> Child {
    let program = program
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    program.spawn().expect("it does not start")
}

async fn end(program: Child) -> Ended {
    let ended = timeout(LIMIT, program.wait_with_output()).await;
    let Output {
        status,
        stdout,
        stderr,
    } = ended.expect("it does not end").unwrap();
    let text = [stdout, stderr].map(|text| String::from_utf8_lossy(&text).into_owned());
    Ended {
        code: status.code(),
        text: text.concat(),
    }
}

/// Runs a program to its end.
pub async fn run(program: &mut Command) -> Ended {
    end(start(program)).await
}

/// Starts a program, and sends it a signal as soon as it has come so far: `KILL`, which it does not hear of, or `TERM`.
pub async fn signal(
    signal: &str,
    program: &mut Command,
    is_so_far: impl AsyncFn() -> bool,
) -> Ended {
    let (mut program, since) = (start(program), Instant::now());
    while !is_so_far().await {
        assert!(since.elapsed() < LIMIT, "it does not come so far");
        if let Some(status) = program.try_wait().unwrap() {
            let text = end(program).await.text;
            panic!("it has ended before that, with {status}: {text}");
        }
        sleep(Duration::from_millis(2)).await;
    }
    match signal {
        "KILL" => program.start_kill().unwrap(),
        _ => {
            let pid = program.id().expect("it has ended before that").to_string();
            let mut kill = Command::new("kill");
            let sent = kill.args(["-s", signal, &pid]).status().await;
            assert!(sent.unwrap().success());
        }
    }
    end(program).await
}
