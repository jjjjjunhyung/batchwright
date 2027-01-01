//! The databases in which the cases are played, and what is in them. This goes past both versions of the crate.

mod mongo;
mod postgres;

use crate::work::Place;
use batchwright::Result;
pub use mongo::Mongodb;
pub use postgres::Postgres;

/// A server with databases.
#[allow(async_fn_in_trait)] // Nobody else uses it.
pub trait Server: Sized + Send + Sync + 'static {
    /// Connects to the server with this address.
    async fn connect(address: &str) -> Result<Self>;

    /// Makes a database with this name. It has the table that the job writes to, and no others.
    async fn make(&self, name: &str) -> Result<Place>;

    /// Ends what dead processes have left open there.
    async fn end_all(&self, place: &Place) -> Result<()>;

    /// Takes away what the job has written.
    async fn empty(&self, place: &Place) -> Result<()>;

    /// Removes a database.
    async fn remove(&self, place: &Place) -> Result<()>;

    /// What the tables say about the last round of the run.
    async fn state(&self, place: &Place) -> Result<State>;

    /// How many rows there are about what each start has done.
    async fn works(&self, place: &Place) -> Result<u64>;
}

/// What is in a database, by what 0.1.0 knows of the tables. Everything that is stored as JSON is the text here.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct State {
    /// The state of the run, and what its job returned. Nothing if there is none.
    pub run: Option<(String, Option<String>)>,
    /// The steps: the name, how many parts there are, the name that it has instead, and whether the job went on without it.
    pub steps: Vec<(String, i32, Option<String>, bool)>,
    /// The parts of all steps.
    pub parts: Vec<Part>,
    /// The items that were set aside.
    pub rejects: Vec<Reject>,
    /// How many leases there are of parts that are done.
    pub leases: u64,
    /// What the job has written: the step, an id and a number.
    pub written: Vec<(String, i64, i64)>,
}

/// The step, the part, the position and the kind of an item that was set aside.
pub type Reject = (String, i32, String, String);

/// A part of a step.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Part {
    /// The step.
    pub step: String,
    /// Which part it is.
    pub part: i32,
    /// What the split has given it.
    pub input: String,
    /// Where reading goes on.
    pub position: Option<String>,
    /// What is on its way out.
    pub sending: Option<String>,
    /// What the step has returned.
    pub output: Option<String>,
    /// Whether it is done.
    pub done: bool,
    /// How many items were read, written, set aside, and are in doubt.
    pub counts: [i64; 4],
}
