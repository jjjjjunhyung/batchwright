//! Restartable batch processing: jobs that read many items, work on them in chunks, and carry on where they were killed.
//!
//! This is for imports, exports, nightly jobs and ETL, the work that Java programs do with Spring Batch. A job is an ordinary `async fn`
//! made of steps. What a step has done is kept in your own database, in the same transaction as the rows that it writes. Kill the
//! process at any moment and start it again: it goes on after the last chunk that was committed, and every row is there once.
//!
#![cfg_attr(
    all(feature = "csv", feature = "postgres", feature = "signal"),
    doc = "```no_run"
)]
#![cfg_attr(
    not(all(feature = "csv", feature = "postgres", feature = "signal")),
    doc = "```ignore"
)]
//! use batchwright::postgres::{Pg, PgTx};
//! use batchwright::{Cx, Error, Job, Result, csv};
//! use std::process::ExitCode;
//!
//! #[derive(serde::Deserialize)]
//! struct Order { id: i64, amount: i64 }
//!
//! async fn import(cx: Cx<PgTx>, file: &str) -> Result<()> {
//!     // 1000 rows in one transaction. Up to 10 bad ones are set aside, each with its reason.
//!     cx.step("load").read(csv::<Order>(file)).chunks(1000).max_rejects(10).write(save).await?;
//!
//!     // Once, however often the job is started.
//!     cx.step("total").tx(async |tx| {
//!         let sql = "insert into totals select sum(amount) from orders";
//!         sqlx::query(sql).execute(&mut **tx).await?;
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
//!     let (ids, amounts): (Vec<_>, Vec<_>) = orders.iter().map(|order| (order.id, order.amount)).unzip();
//!     let sql = "insert into orders (id, amount) select * from unnest($1::bigint[], $2::bigint[])";
//!     sqlx::query(sql).bind(ids).bind(amounts).execute(&mut **tx).await?;
//!     Ok(())
//! }
//!
//! async fn run() -> Result<(), Error> {
//!     let store = Pg::connect("postgres://localhost/shop").await?;
//!     store.prepare().await?; // makes the tables of this crate, if they are not there
//!
//!     // The name of the job, and the key of the run. The same two again go on with the same run.
//!     let job = Job::new("import-orders", "2026-12-27").stop_on_signals();
//!     let report = job.run(&store, async |cx| import(cx, "orders.csv").await).await?;
//!     println!("{report}");
//!     if !report.is_clean() {
//!         eprintln!("some rows were set aside, and somebody has to look at them");
//!     }
//!     Ok(())
//! }
//!
//! #[tokio::main]
//! async fn main() -> ExitCode {
//!     match run().await {
//!         Ok(()) => ExitCode::SUCCESS,
//!         Err(error) => {
//!             eprintln!("{error:?}");
//!             error.exit_code().into()
//!         }
//!     }
//! }
//! ```
//!
//! # Which function for what
//!
//! | | |
//! |---|---|
//! | Start a job, or go on with one that was killed | [`Job::new`] with a name and a key, and [`Job::run`]. Beside the work of a server [`Job::spawn`] |
//! | Do something once | [`Step::tx`] in a transaction of the database, [`Step::run`] for everything else |
//! | Read from a database | [`postgres::rows`], [`mysql::rows`] or [`mongodb::documents`], and [`pages`] with a query of your own |
//! | Read files | [`csv`](fn@csv), [`fixed_width`], [`json_lines`], [`json_array`] and [`lines`], several of them with [`files`], and packed ones with their function `unpack` |
//! | Read something else | [`list`] for what the program has already, and a [`Source`] of your own for the rest |
//! | Change items, or leave some out | [`map`](Reading::map) and [`filter_map`](Reading::filter_map). [`map_chunk`](Reading::map_chunk) takes a whole chunk with one call, and [`compute`](Reading::compute) works on several cores |
//! | Write into the database | [`write`](Reading::write), and [`write_each`](Reading::write_each) for input with many bad items |
//! | Write a file | [`write_to`](Reading::write_to) with an [`OutFile`] |
//! | Send items to a service or a broker | [`send_one`](Reading::send_one) with a call for each, [`send_each`](Reading::send_each) and [`send`](Reading::send) with one for many. [`Doubt`] says what becomes of those without an answer |
//! | Skip bad items | [`max_rejects`](Reading::max_rejects) or [`max_reject_share`](Reading::max_reject_share), and [`keep_rejected`](Reading::keep_rejected) for a look at them later. With [`bad`] and [`fatal`] a function says who is to blame |
//! | Retry | The engine does so by itself if the database is away or a connection was lost. For everything else a function says [`passing`]. [`tries`](Reading::tries), [`Job::patience`] and [`Job::pauses`] set how often and for how long |
//! | Be faster | [`chunks`](Reading::chunks), [`at_once`](Reading::at_once), [`parts`](Step::parts), [`ahead`](Reading::ahead), the [`pieces`](Lines::pieces) of a file, and the same job in more processes |
//! | End in time | [`Job::stop_on_signals`] and [`Job::stop_within`], and [`Error::exit_code`] for whoever has started the program |
//! | See what has happened | [`Report::is_clean`], the log through `tracing`, [`Job::watch`] for metrics, the history in the [`store`], and the commands of [`operate`] |
//! | Test a job | [`memory`] needs no database, and [`testing::at_every_crash`] lets the job die at every moment |
//!
//! # How often something happens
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
//! # Words
//!
//! | Here | Elsewhere |
//! |---|---|
//! | run | the name of a job and a key, such as `import-orders` and `2026-12-27`. Spring Batch calls it a job instance |
//! | start | one process that works on a run, from the beginning of [`Job::run`] to its end: an execution, or an attempt |
//! | part | a partition of a step, which one process has at a time |
//! | set aside | skipped, with the reason in the table `batchwright_reject` |
//! | a passing error | a transient one, after which the same can work the next time |
//! | in doubt | sent, and nobody knows whether it has arrived |
//!
//! # Features
//!
//! | Feature | | Needs |
//! |---|---|---|
//! | `postgres` | keeps the runs in PostgreSQL 13 to 19, through sqlx 0.9: [`postgres`] | Rust 1.94 |
//! | `mysql` | the same in MySQL 8.4 or MariaDB 11.8, also through sqlx 0.9: [`mysql`] | Rust 1.94 |
//! | `mongodb` | the same in MongoDB 6.0 to 9.0, through the official driver 3: [`mongodb`] | Rust 1.94.1 |
//! | `csv`, on by default | reads files with delimiters, and those whose columns have a fixed width. The other formats need no feature | Rust 1.85 |
//! | `signal`, on by default | [`Job::stop_on_signals`] | Rust 1.85 |
//! | `testing` | lets the process of a job die at every moment of a test. It is for the tests of a program, so it belongs to the `dev-dependencies`: [`testing`] | Rust 1.85 |
//! | `cli` | the program `batchwright`, which looks at the runs in any of these databases and changes them. It is for `cargo install`. A program of yours has the same commands without a feature, see [`operate`] | Rust 1.94.1 |
//!
//! Everything else, such as [`memory`], needs no feature and Rust 1.85.
//!
//! # Where to read on
//!
//! The [guide](guide/index.html) has six chapters: [the first job](guide/first_job/index.html), [from a table to a
//! table](guide/tables/index.html), [sending things outside](guide/sending/index.html), [choosing the
//! settings](guide/settings/index.html), [running it](guide/operation/index.html), and [coming from Spring
//! Batch](guide/spring_batch/index.html).
//!
//! The repository has the [rules] that the engine follows, each with a number such as R12 and with tests, the [tables] with what to ask them, what
//! stays the same in [all versions 1.x][stability], and a [comparison with Spring Batch][spring-batch].
//!
// A version of the documentation leads to the rules of this version.
#![doc = concat!("[rules]: https://github.com/jjjjjunhyung/batchwright/blob/v", env!("CARGO_PKG_VERSION"), "/docs/rules.md")]
#![doc = concat!("[tables]: https://github.com/jjjjjunhyung/batchwright/blob/v", env!("CARGO_PKG_VERSION"), "/docs/tables.md")]
#![doc = concat!("[stability]: https://github.com/jjjjjunhyung/batchwright/blob/v", env!("CARGO_PKG_VERSION"), "/docs/stability.md")]
#![doc = concat!("[spring-batch]: https://github.com/jjjjjunhyung/batchwright/blob/v", env!("CARGO_PKG_VERSION"), "/docs/spring-batch.md")]
// What needs a feature has no page without it. Then its link leads to the list of the features.
#![cfg_attr(
    feature = "postgres",
    doc = "[`postgres`]: mod@postgres\n[`postgres::rows`]: postgres::rows"
)]
#![cfg_attr(
    not(feature = "postgres"),
    doc = "[`postgres`]: #features\n[`postgres::rows`]: #features"
)]
#![cfg_attr(
    feature = "mysql",
    doc = "[`mysql`]: mod@mysql\n[`mysql::rows`]: mysql::rows"
)]
#![cfg_attr(
    not(feature = "mysql"),
    doc = "[`mysql`]: #features\n[`mysql::rows`]: #features"
)]
#![cfg_attr(
    feature = "mongodb",
    doc = "[`mongodb`]: mod@mongodb\n[`mongodb::documents`]: mongodb::documents"
)]
#![cfg_attr(
    not(feature = "mongodb"),
    doc = "[`mongodb`]: #features\n[`mongodb::documents`]: #features"
)]
#![cfg_attr(
    feature = "testing",
    doc = "[`testing`]: mod@testing\n[`testing::at_every_crash`]: testing::at_every_crash"
)]
#![cfg_attr(
    not(feature = "testing"),
    doc = "[`testing`]: #features\n[`testing::at_every_crash`]: #features"
)]

/// Compiles the example of the README.
#[cfg(all(doctest, feature = "csv", feature = "postgres", feature = "signal"))]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

mod chunk;
#[cfg(any(feature = "mysql", feature = "postgres"))]
mod each;
mod error;
mod files;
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
