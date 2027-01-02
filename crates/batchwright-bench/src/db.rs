//! What a job and a loop by hand need from a database. Both write their rows with the same function, so that the difference
//! between them is the engine alone.

use batchwright::store::Store;
use batchwright::{Result, Source};
use serde::{Deserialize, Serialize};

/// A row of every table here, and of the file.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Row {
    #[serde(alias = "_id")]
    pub id: i64,
    pub amount: i64,
}

/// The amount that the database refuses.
pub const REFUSED: i64 = -1;

/// A database. Another one needs a file like `postgres.rs` and a line in `main.rs`.
pub trait Db: Clone + Send + Sync + 'static {
    type Tx: Send + 'static;
    type Store: Store<Tx = Self::Tx> + Clone;
    /// What a statement goes through. A transaction of the engine has the same as that of somebody else.
    type Link: Send;
    /// A connection of somebody who works without the engine.
    type Hand: Hand<Link = Self::Link>;

    /// Which database this is, as its address begins.
    const SCHEME: &str;

    /// Everything is in a database with this name. It is made on the server with this address if it is not there.
    async fn connect(address: &str, name: &str) -> Result<Self>;
    /// Removes the database with all that is in it.
    #[cfg(test)]
    async fn remove(self) -> Result<()>;
    fn store(&self) -> &Self::Store;
    fn link(tx: &mut Self::Tx) -> &mut Self::Link;
    async fn hand(&self) -> Result<Self::Hand>;

    /// The name of the database for a person, with its version.
    async fn name(&self) -> Result<String>;
    /// Makes the tables of the engine, and one with so many rows from which others are copied.
    async fn prepare(&self, source: &[Row]) -> Result<()>;
    /// Makes the tables that are written to anew, and lets the database finish what it does later otherwise.
    async fn clear(&self) -> Result<()>;
    /// How many rows were written, and the sum of their amounts.
    async fn written(&self) -> Result<(i64, i64)>;

    /// The rows from which others are copied, as a job reads them.
    fn rows(&self) -> impl Source<Item = Row>;
    /// The same, as a loop by hand asks for them: those behind this id.
    async fn page(&self, after: i64, rows: usize) -> Result<Vec<Row>>;

    /// Writes rows in the transaction that is open.
    fn insert(
        &self,
        link: &mut Self::Link,
        rows: &[Row],
    ) -> impl Future<Output = Result<()>> + Send;
    /// Notes in the transaction that is open how far a loop by hand has come.
    fn save(
        &self,
        link: &mut Self::Link,
        what: &str,
        at: i64,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Where a loop by hand goes on.
    fn saved(&self, link: &mut Self::Link, what: &str) -> impl Future<Output = Result<i64>> + Send;
    /// Writes the rows that the database takes, notes the others with the reason, and how far the loop has come, all of it in one
    /// transaction if the database can do that. It finds them in the way that suits the database best.
    async fn insert_good(&self, hand: &mut Self::Hand, rows: &[Row], at: i64) -> Result<()>;
}

/// A connection of somebody who works without the engine.
pub trait Hand: Send + 'static {
    type Link;

    fn begin(&mut self) -> impl Future<Output = Result<()>> + Send;
    fn commit(&mut self) -> impl Future<Output = Result<()>> + Send;
    fn link(&mut self) -> &mut Self::Link;
}
