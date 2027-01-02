//! What the job needs from a database.

use batchwright::Result;
use batchwright::store::Store;
use serde::{Deserialize, Serialize};

/// A row of the file: how often a version of a crate was downloaded on this day.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct Count {
    #[serde(rename = "version_id")]
    pub version: i64,
    pub downloads: i64,
}

/// What a day comes to.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Total {
    pub versions: i64,
    pub downloads: i64,
}

/// There are three tables. `downloads` has the rows of some days, `sums` for each version how many of these days have it and how
/// often it was downloaded on all of them, and `days` what each day comes to, also if its rows are gone by now.
pub trait Db: Clone + Send + Sync + 'static {
    type Tx: Send + 'static;
    type Store: Store<Tx = Self::Tx> + Clone;

    async fn connect(address: &str) -> Result<Self>;
    fn store(&self) -> &Self::Store;
    /// Makes the tables, those of the engine as well, or brings them up to date.
    async fn prepare(&self) -> Result<()>;

    async fn insert(&self, tx: &mut Self::Tx, day: &str, rows: &[Count]) -> Result<()>;
    /// Adds the rows of a day to the sums, or takes them out again. No row stays for a version that none of the days has.
    async fn sum(&self, tx: &mut Self::Tx, rows: &[Count], goes: Goes) -> Result<()>;
    async fn remove(&self, tx: &mut Self::Tx, day: &str, rows: &[Count]) -> Result<()>;
    /// Rows of a day in the order of their versions.
    fn page(
        &self,
        day: &str,
        after: Option<i64>,
    ) -> impl Future<Output = Result<Vec<Count>>> + Send;
    /// The days whose rows are there, without the last ones that came in.
    async fn too_old(&self, keep: u32) -> Result<Vec<String>>;
    /// Notes what the day comes to, and which days have no rows any more.
    async fn total(&self, tx: &mut Self::Tx, day: &str) -> Result<Total>;
}

/// Whether rows come or go.
#[derive(Debug, Clone, Copy)]
pub enum Goes {
    In,
    Out,
}

impl Goes {
    /// What their numbers are multiplied with.
    pub fn sign(self) -> i64 {
        match self {
            Goes::In => 1,
            Goes::Out => -1,
        }
    }
}
