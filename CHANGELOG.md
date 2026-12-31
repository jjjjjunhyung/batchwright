# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- If the database refuses the data of a chunk, its first half is written, and then the rest. An item is only set aside
  if it is refused on its own, after everything before it was saved. Before, the second of two changes of the same row
  in one `insert .. on conflict do update` was set aside, and the older value stayed. A chunk with many bad items also
  takes far less time.
- The tables in PostgreSQL have version 2. Call `prepare` once after you have changed the program: it brings the tables
  of 0.0.1 up to date. A program with 0.0.1 refuses them after that. In MongoDB nothing has changed.
- In PostgreSQL the engine opens up to four connections more than the pool may have: for its own calls, for what is
  written about items that were sent, for the heartbeat, and to ask whether a transaction is still there.
- In MongoDB no more functions work in a transaction at the same time than `maxPoolSize` less two. `Mongo::connect`
  refuses less than three, and `prepare` a server without transactions.
- `csv` refuses what can be read only once, such as `/dev/stdin` and a pipe. A step that went on after a crash found
  nothing there, and the run was completed without the rest.

### Fixed

- A type that asks for any value, such as `rust_decimal::Decimal` or what is behind `#[serde(flatten)]`, gets the
  amount that is in the file. It got an `f64`, and 99999999999999.99 became 99999999999999.98.
- A lost network, a host that is not found, the time limit of `tokio::time::timeout` and the usual messages of hyper and
  reqwest are not blamed on an item any more. Neither is an error of the other database.
- PostgreSQL: more parts at the same time than there are connections wait for each other instead of failing, and what
  was sent is noted meanwhile. The wait does not count for any time limit.
- PostgreSQL: a function that works for longer than a third of the lease can use `repeatable read` and `serializable`.
- PostgreSQL: a `statement_timeout` of the role does not end a start whose own statement waits for somebody else.
- PostgreSQL: what a function sets for the whole session does not reach other functions and jobs.
- PostgreSQL 13: `abandon`, `again` and `unblock` work.
- PostgreSQL: old runs can be deleted in a database with a publication for all tables.
- PostgreSQL: the error says so if the server refuses connections.
- `csv` into a type with a list of values that take no field, such as `Vec<()>`, is an error of the row. It never came
  to an end.
- MongoDB: more errors that say something about a document set that one aside, instead of ending the step. A server
  that ends during a login and one that is overloaded are tried again.
- MongoDB: the crate compiles if a program turns on the feature `bson-3` of the driver, and works with `apiStrict`.
- MongoDB: many runs in one program keep their leases.

## [0.0.1] - 2026-12-29

### Added

- The engine: runs, steps, chunks, parts and sending, by the rules in `docs/rules.md`.
- The feature `postgres` keeps runs in PostgreSQL, the feature `mongodb` in MongoDB.
- If the server of the database vanishes in the middle of a transaction, the function that works in it is cut
  off and called again as soon as a server answers.

[Unreleased]: https://github.com/jjjjjunhyung/batchwright/compare/v0.0.1...HEAD
[0.0.1]: https://github.com/jjjjjunhyung/batchwright/releases/tag/v0.0.1
