//! What the tests of the examples need: databases of their own, programs that run in them, and what is printed on a page.

#![allow(dead_code)] // No file with tests needs all of it.

use batchwright::Result;
use batchwright::mongodb::Mongo;
use batchwright::mysql::Mysql;
use batchwright::postgres::Pg;
use batchwright_testkit::conformance::{new_name, server};
use futures_util::FutureExt;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, PgConnection};
use std::fmt;
use std::fs::File;
use std::io::Read;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// A new database with the tables of an example and with those of the engine. The examples that the test calls work in it, and the
/// programs that it starts.
pub struct Shop<S> {
    pub store: S,
    pub address: String,
    pub name: String,
}

/// Runs a test in such a database, which goes away after that. Without a server it is skipped.
pub async fn on_postgres(
    tables: &str,
    test: impl AsyncFnOnce(&Shop<Pg>) -> Result<()>,
) -> Result<()> {
    let Some(server) = server("BATCHWRIGHT_PG") else {
        return Ok(());
    };
    let (name, address) = new_database(&server);
    let mut admin = PgConnection::connect(&server).await?;
    let create = AssertSqlSafe(format!("create database {name}"));
    sqlx::query(create).execute(&mut admin).await?;
    let store = Pg::connect(&address).await?;
    store.prepare().await?;
    sqlx::raw_sql(AssertSqlSafe(tables.to_owned()))
        .execute(store.pool())
        .await?;
    let shop = Shop::new(store, address, name);
    let tested = AssertUnwindSafe(test(&shop)).catch_unwind().await;
    let drop = AssertSqlSafe(format!("drop database {} with (force)", shop.name));
    sqlx::query(drop).execute(&mut admin).await?;
    tested.unwrap_or_else(|panic| resume_unwind(panic))
}

/// The same once on MySQL and once on MariaDB.
pub async fn on_mysql(tables: &str, test: impl AsyncFn(&Shop<Mysql>) -> Result<()>) -> Result<()> {
    for variable in ["BATCHWRIGHT_MYSQL", "BATCHWRIGHT_MARIADB"] {
        let Some(server) = server(variable) else {
            continue;
        };
        let (name, address) = new_database(&server);
        let mut admin = MySqlConnection::connect(&server).await?;
        let create = AssertSqlSafe(format!("create database {name}"));
        sqlx::raw_sql(create).execute(&mut admin).await?;
        let store = Mysql::connect(&address).await?;
        store.prepare().await?;
        sqlx::raw_sql(AssertSqlSafe(tables.to_owned()))
            .execute(store.pool())
            .await?;
        let shop = Shop::new(store, address, name);
        let tested = AssertUnwindSafe(test(&shop)).catch_unwind().await;
        let drop = AssertSqlSafe(format!("drop database {}", shop.name));
        sqlx::raw_sql(drop).execute(&mut admin).await?;
        tested.unwrap_or_else(|panic| resume_unwind(panic))?;
    }
    Ok(())
}

/// The same on MongoDB, with these collections.
pub async fn on_mongodb(
    collections: &[&str],
    test: impl AsyncFnOnce(&Shop<Mongo>) -> Result<()>,
) -> Result<()> {
    let Some(address) = server("BATCHWRIGHT_MONGODB") else {
        return Ok(());
    };
    let name = new_name();
    let store = Mongo::connect(&address, &name).await?;
    store.prepare().await?;
    let database = store.client().database(&name);
    for collection in collections {
        database.create_collection(*collection).await?;
    }
    let shop = Shop::new(store, address, name);
    let tested = AssertUnwindSafe(test(&shop)).catch_unwind().await;
    database.drop().await?;
    tested.unwrap_or_else(|panic| resume_unwind(panic))
}

/// A name that nobody else has, and the address of the database with this name on the same server.
fn new_database(server: &str) -> (String, String) {
    let name = new_name();
    let (host, _) = server.rsplit_once('/').expect("an address has a database");
    (name.clone(), format!("{host}/{name}"))
}

/// How a program ended, and what it has said.
pub struct Said {
    pub code: Option<i32>,
    pub out: String,
    pub errors: String,
}

impl fmt::Display for Said {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}\n{}\n{}", self.code, self.out, self.errors)
    }
}

impl<S> Shop<S> {
    fn new(store: S, address: String, name: String) -> Self {
        batchwright_guide::work_in(&address, &name);
        Shop {
            store,
            address,
            name,
        }
    }

    /// One of the programs in the documentation, with this database.
    pub fn program(&self, name: &str, folder: &Path, args: &[&str]) -> Command {
        let mut program = Command::new(env!("CARGO_BIN_EXE_batchwright-guide"));
        program.env("PROGRAM", name).args(args).current_dir(folder);
        program.env("DATABASE_URL", &self.address);
        program.env("MONGODB_URI", &self.address);
        program.env("DATABASE_NAME", &self.name);
        program.stdin(Stdio::null());
        program
    }

    /// Runs it to its end.
    pub fn run(&self, name: &str, folder: &Path, args: &[&str]) -> Said {
        let output = self.program(name, folder, args).output();
        let output = output.expect("it cannot be started");
        Said {
            code: output.status.code(),
            out: String::from_utf8(output.stdout).expect("it is UTF-8"),
            errors: String::from_utf8(output.stderr).expect("it is UTF-8"),
        }
    }
}

impl Shop<Pg> {
    pub async fn run_sql(&self, sql: &str) -> Result<()> {
        let done = sqlx::raw_sql(AssertSqlSafe(sql.to_owned()));
        done.execute(self.store.pool()).await?;
        Ok(())
    }

    /// The first column of the first row.
    pub async fn one<T>(&self, sql: &str) -> Result<T>
    where
        T: Send + Unpin + for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres>,
    {
        let one = sqlx::query_scalar(AssertSqlSafe(sql.to_owned()));
        Ok(one.fetch_one(self.store.pool()).await?)
    }

    /// Waits until this is true.
    pub async fn until(&self, sql: &str) -> Result<()> {
        let waiting = async {
            while !self.one::<bool>(sql).await? {
                sleep(Duration::from_millis(2)).await;
            }
            Ok(())
        };
        timeout(Duration::from_secs(60), waiting).await?
    }

    /// As if so much time had gone by that every lease is over.
    pub async fn let_leases_run_out(&self) -> Result<()> {
        self.run_sql(
            "update batchwright_lease set until = now() - interval '1 second';
             update batchwright_start set until = now() - interval '1 second' where ended_at is null",
        )
        .await
    }
}

/// A folder of its own for the files of a test, without any of an earlier one.
pub fn folder(name: &str) -> PathBuf {
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).expect("it cannot be made");
    folder
}

/// What stands on a page between the fences for this language, the first one with the number 0.
pub fn block(page: &str, language: &str, number: usize) -> String {
    let fence = format!("```{language}\n");
    let mut blocks = page.split(&*fence).skip(1);
    let block = blocks.nth(number).expect("there are not so many");
    block.split("```").next().unwrap_or(block).to_owned()
}

/// Lets a shell do what the page says, in this folder.
pub fn sh(folder: &Path, commands: &str) {
    let mut shell = Command::new("sh");
    shell.arg("-ec").arg(commands).current_dir(folder);
    let done = shell.status().expect("there is no shell");
    assert!(done.success(), "{commands}");
}

/// What is in a file by now.
pub fn read(path: &Path) -> String {
    let mut text = String::new();
    let mut file = File::open(path).expect("it is not there");
    file.read_to_string(&mut text).expect("it is UTF-8");
    text
}

/// The text with `#` in the place of every number, because these are others each time. One or many seconds look the same.
pub fn without_numbers(text: &str) -> String {
    let mut out = String::new();
    let mut letters = text.chars().peekable();
    while let Some(letter) = letters.next() {
        if !letter.is_ascii_digit() {
            out.push(letter);
            continue;
        }
        while letters
            .next_if(|c| c.is_ascii_digit() || ",.".contains(*c))
            .is_some()
        {}
        out.push('#');
    }
    out.replace("# ms", "# s")
}

/// Whether a program says what the page says that it does: each line of the log with the same words and fields, in this order.
pub fn assert_logs(said: &str, printed: &str) {
    let said = without_numbers(said);
    let mut lines = said.lines();
    for line in without_numbers(printed).lines() {
        let (level, words) = line.split_once(' ').expect("it begins with a level");
        let there = lines.any(|one| one.contains(&format!(" {level} ")) && one.ends_with(words));
        assert!(there, "nothing says `{line}` in its place:\n{said}");
    }
}

/// The words of an output for people. Where a line ends depends on the numbers, and how long ago something was on the reader.
pub fn words(text: &str) -> Vec<String> {
    let mut text = without_numbers(text);
    for ago in ["# hours ago", "# minutes ago", "# seconds ago"] {
        text = text.replace(ago, "just now");
    }
    text.split_whitespace().map(Into::into).collect()
}

/// Whether an output for people has all words that the page shows.
pub fn assert_words(said: &str, printed: &str) {
    let there = words(said);
    for word in words(printed) {
        assert!(there.contains(&word), "`{word}` is not there:\n{said}");
    }
}
