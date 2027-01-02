//! What the jobs and the checks need from a database.

use crate::plan::{Case, Row};
use batchwright::store::{Counts, Store};
use batchwright::{BoxError, Result};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// The table all cases read from.
pub const SOURCE: &str = "chaos_source";

/// The tables of a case: the rows it wrote, what its `.tx` steps did, what `send_then` noted, and
/// every call that went outside.
pub const TABLES: [&str; 4] = ["out", "once", "told", "calls"];

pub trait Db: Clone + Send + Sync + 'static {
    type Tx: Send + 'static;
    type Store: Store<Tx = Self::Tx> + Clone;

    /// Does not wait for the database, because a process can also begin while it is away.
    /// `name` is what the database calls the connections.
    async fn connect(url: &str, name: &str) -> Result<Self>;
    fn store(&self) -> &Self::Store;

    /// Makes the tables of the engine and the source.
    async fn prepare(&self) -> Result<()>;
    async fn make_tables(&self, case: &Case) -> Result<()>;
    async fn drop_tables(&self, case: &Case) -> Result<()>;

    /// Rows of the source.
    fn page(&self, after: i64, to: i64) -> impl Future<Output = Result<Vec<Row>>> + Send;
    async fn insert(&self, tx: &mut Self::Tx, table: &str, rows: &[Row]) -> Result<()>;
    async fn sum(&self, tx: &mut Self::Tx, table: &str) -> Result<i64>;
    /// Inserts outside of any transaction.
    async fn add(&self, table: &str, rows: &[Row]) -> Result<()>;

    /// All rows, in order.
    async fn rows(&self, table: &str) -> Result<Vec<Row>>;
    async fn kept(&self, key: &str) -> Result<Kept>;

    /// The transactions that the processes of a case have left open, each by a name of its own. They
    /// can hold up others until the server ends them.
    async fn left_open(&self, case: &Case) -> Result<BTreeMap<String, Left>>;

    /// Ends the connections of this name, or those of all processes.
    async fn end_connections(&self, name: Option<&str>) -> Result<()>;
    /// What the database is doing for a case, for a person to read.
    async fn look(&self, case: &Case) -> Result<String>;

    /// The address of the database that the tests use on this server.
    #[cfg(test)]
    async fn for_tests(server: &str) -> Result<String> {
        Ok(server.to_owned())
    }
}

/// A transaction that a process has left open.
#[derive(Debug)]
pub struct Left {
    /// The name of the process, as its connections have it.
    pub by: String,
    /// What the database says about it.
    pub about: String,
    /// Whether it can have only begun, which is in nobody's way. Then the database does not say more, and the log of the process has to.
    pub may_have_only_begun: bool,
}

impl Left {
    /// From a name for it, that of the process and what the database says, if that only shows transactions in which something was done.
    pub fn of((name, by, about): (String, String, String)) -> (String, Self) {
        let left = Left {
            by,
            about,
            may_have_only_begun: false,
        };
        (name, left)
    }
}

/// What the tables of the engine say about a run.
#[derive(Debug)]
pub struct Kept {
    pub state: String,
    pub value: Option<String>,
    pub parts: Vec<PartKept>,
    pub rejects: Vec<RejectKept>,
    /// Leases of parts that are done.
    pub leases: u64,
    /// How the starts ended.
    pub endings: Vec<Option<String>>,
}

#[derive(Debug)]
pub struct PartKept {
    pub step: String,
    pub part: i32,
    pub done: bool,
    pub sending: Option<String>,
    pub counts: Counts,
}

#[derive(Debug)]
pub struct RejectKept {
    pub step: String,
    pub part: i32,
    pub kind: String,
    pub position: Value,
}

pub fn counts(read: i64, written: i64, rejected: i64, in_doubt: i64) -> Counts {
    let mut counts = Counts::default();
    counts.read = read as u64;
    counts.written = written as u64;
    counts.rejected = rejected as u64;
    counts.in_doubt = in_doubt as u64;
    counts
}

/// For the parent, whose own connections can be ended as well. Somebody can also have ended the server, which takes its time until it is back.
pub async fn insist<T>(mut ask: impl AsyncFnMut() -> Result<T>) -> Result<T> {
    let mut last: Option<BoxError> = None;
    for _ in 0..240 {
        match tokio::time::timeout(Duration::from_secs(10), ask()).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(e)) => last = Some(e),
            Err(e) => last = Some(e.into()),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(last.expect("it was tried"))
}
