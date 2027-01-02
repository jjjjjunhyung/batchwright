//! Batch jobs that carry on where they were killed.
//!
//! A job is an ordinary `async fn`. It is made of steps, and what a step has done is kept in
//! your database, in the same transaction as the rows it writes. Kill the process at any moment
//! and start it again: it goes on after the last chunk that was committed, and every row is
//! there once.
//!
//! ```no_run
//! # mod postgres { pub type PgTx = (); }
//! use batchwright::{Cx, Job, Result, csv};
//! # /*
//! use batchwright::postgres::PgTx;
//! # */ use postgres::PgTx;
//!
//! #[derive(serde::Deserialize)]
//! struct Order { id: i64, amount: i64 }
//!
//! async fn import(cx: Cx<PgTx>, file: &str) -> Result<()> {
//!     cx.step("load").read(csv::<Order>(file)).chunks(1000).write(save).await?;
//!     cx.step("total").tx(async |tx| {
//!         // insert into totals select sum(amount) from orders
//!         # let _ = tx;
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
//!     // insert into orders ...
//!     # let _ = (tx, orders);
//!     Ok(())
//! }
//!
//! # async fn start<S: batchwright::store::Store<Tx = PgTx> + Clone>(store: S) -> Result<()> {
//! // The name of the job and the key of the run. The same key goes on with the same run.
//! let report = Job::new("import-orders", "2026-12-27")
//!     .run(&store, async |cx| import(cx, "orders.csv").await)
//!     .await?;
//! # drop(report); Ok(()) }
//! ```
//!
//! The [guide] begins with a first job and ends with the nights in production.
//!
//! # What a step can do
//!
//! | | Where the work goes | How often |
//! |---|---|---|
//! | [`read`](Step::read)`(..)`[`.write`](Reading::write) | items, into the database, in chunks | exactly once |
//! | [`tx`](Step::tx) | one transaction | exactly once |
//! | [`read`](Step::read)`(..)`[`.write_to`](Reading::write_to) | items, into a file, in chunks | once, and the file gets its name when it is whole |
//! | [`read`](Step::read)`(..)`[`.send`](Reading::send) | items, to somewhere else, in chunks | once, and after a crash the chunk that is in doubt is sent again or recorded |
//! | [`run`](Step::run) | anything | at least once |
//! | [`parts`](Step::parts)`(..)`[`.each`](Parts::each) | any of these, for many parts at the same time | as above |
//!
//! Several processes can work on the same run: start the same job with the same key more than
//! once. Each part belongs to one of them at a time, and if one dies, the others take over.
//!
//! # Features
//!
//! - `postgres`: the module of this name keeps the runs in PostgreSQL, through sqlx. Needs Rust 1.94.
//! - `mysql`: the same in MySQL or MariaDB, also through sqlx. Needs Rust 1.94.
//! - `mongodb`: the same in MongoDB, through the official driver. Needs Rust 1.94.1.
//! - `csv`, on by default: reads files with delimiters, and those whose columns have a fixed width. The other formats need no
//!   feature.
//! - `signal`, on by default: [`Job::stop_on_signals`].
//! - `cli`: the program `batchwright`, which looks at the runs in any of these databases and changes them. It is for
//!   `cargo install`. A program of yours has the same commands without a feature, see [`operate`].
//! - `testing`: the module of this name, which lets the process of a job die at every moment of a test. It is for the tests of a program,
//!   so it belongs to the `dev-dependencies`.
//!
//! The rules behind this are in [`docs/rules.md`](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md) of the
//! repository, each with a number.

/// Compiles the example of the README.
#[cfg(all(doctest, feature = "csv", feature = "postgres"))]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

mod chunk;
#[cfg(any(feature = "mysql", feature = "postgres"))]
mod each;
mod error;
mod files;
#[cfg(any(doc, doctest))]
pub mod guide;
mod held;
mod job;
mod json;
pub mod memory;
#[cfg(feature = "mongodb")]
pub mod mongodb;
#[cfg(feature = "mysql")]
pub mod mysql;
pub mod operate;
#[cfg(feature = "postgres")]
pub mod postgres;
mod progress;
mod report;
mod shared;
mod signals;
mod source;
mod step;
mod steps;
pub mod store;
#[cfg(feature = "testing")]
pub mod testing;
mod words;

/// Whether the driver of one of the databases says that its error passes (R19). A function can use both, and only one of them
/// keeps the history.
fn is_passing_elsewhere(error: &(dyn std::error::Error + 'static)) -> bool {
    let judges: &[fn(&(dyn std::error::Error + 'static)) -> Option<store::Cause>] = &[
        #[cfg(feature = "postgres")]
        postgres::cause,
        #[cfg(feature = "mysql")]
        mysql::cause,
        #[cfg(feature = "mongodb")]
        mongodb::cause,
    ];
    judges
        .iter()
        .any(|judge| judge(error) == Some(store::Cause::Passing))
}

pub use chunk::{Doubt, FilterMap, Keep, Map, MapChunk, Process, Reading, Single};
pub use error::{BoxError, Error, ErrorKind, Result, bad, fatal, not_sent, passing, raw};
#[cfg(feature = "csv")]
pub use files::csv::{Csv, CsvPosition, CsvReader, csv, csv_line};
#[cfg(feature = "csv")]
pub use files::fixed_width::{Column, FixedWidth, FixedWidthReader, fixed_width};
pub use files::json_array::{JsonArray, JsonArrayPosition, JsonArrayReader, json_array};
pub use files::json_lines::{JsonLines, JsonLinesReader, json_line, json_lines};
pub use files::lines::{LinePosition, Lines, LinesReader, lines};
pub use files::many::{Files, FilesPosition, FilesReader, files};
pub use files::out::OutFile;
pub use files::packed::PackedFile;
pub use files::pieces::Piece;
pub use job::{Job, Spawned};
pub use json::as_json;
pub use progress::{Progress, Times};
pub use report::Report;
pub use source::{
    Ahead, AheadReader, Compute, ComputeReader, List, ListReader, Pages, PagesReader, Reader,
    Record, Source, WithPosition, list, pages,
};
pub use step::{Cx, Part, Parts, Step};
pub use steps::StepReport;
pub use store::Counts;
