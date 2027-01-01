# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2027-01-01

### Added

- `tracing`: every start says when it begins and ends, what its steps have done, which items were set aside, what it
  waits for and why something is tried again. `Report::elapsed` and `StepReport::elapsed` say how long it took.
- `.send_each(..)` and `.send_each_then(..)`: a function that has an answer for each item. One item that cannot be sent
  is set aside, and only those without an answer are in doubt.
- `.write_each(..)`: a function that finds the bad items itself. The chunk is saved in one transaction, however many of
  them there are.
- `bad(error)` and `fatal(error)` say who is to blame, beside `passing(error)`. `.tries(5)` limits how often an item is
  tried.
- `.parts(..).max_rejects(100)`: a limit for bad items in all parts of a step together.
- `cx.go_on_without(error)`: the job goes on without a step that has failed, and so do all later starts. What the step
  may have sent without an answer is recorded as in doubt.
- `cx.step(..).formerly("old name")` for a step that was renamed while a run is open. A process with the older program
  is refused if the run knows the step by its new name, so the two never both do its work.
- `store.drop_step(..)` for a step that the program does not have any more. It counts as done then, and the run can be
  completed without it.
- `cx.step(..).time_limit(..)` and `.patience(..)` for one step.
- `Job::alone`: refuses to work beside another process, with an error of the kind `Running`.
- `Job::spawn`: a job beside the other work of a server. `tokio::spawn` refuses most jobs.
- `Job::mask`: keeps data out of the errors that are stored and logged.
- `store.stop(..)` asks all processes that work on a run to stop. `store.runs(..)`, `store.steps(run)` and
  `store.rejects(run, ..)` read what is saved, and `store.delete(..)` removes old runs.
- `.with_position()`: the functions get each item with the place where it was read.
- `batchwright::memory`: runs without a database, for tests and for jobs that nobody has to carry on.
- `Pg::connect(address)`, `Pg::pool()`, and `Pg::max_transactions(..)` for a program that must not open many
  connections.
- `csv` reads files with other quotes, comments, spaces around fields, lines above the header, rows of different lengths
  and other encodings. `CsvPosition::line()` says on which line a row is, and `.by_time()` knows a large file by its
  size and time instead of reading it once more.

### Changed

- If the database refuses the data of a chunk, its first half is written, and then the rest. An item is only set aside
  if it is refused on its own, after everything before it was saved. Before, the second of two changes of the same row
  in one `insert .. on conflict do update` was set aside, and the older value stayed. A chunk with many bad items also
  takes far less time.
- The tables have version 2. Call `prepare` once after you have changed the program: it brings those of 0.0.1 up to
  date. A program with 0.0.1 refuses them after that.
- In PostgreSQL the engine opens up to four connections more than the pool may have: for its own calls, for what is
  written about items that were sent, for the heartbeat, and to ask whether a transaction is still there.
- In MongoDB no more functions work in a transaction at the same time than `maxPoolSize` less two. `Mongo::connect`
  refuses less than three, and `prepare` a server without transactions.
- `csv` refuses what can be read only once, such as `/dev/stdin` and a pipe. A step that went on after a crash found
  nothing there, and the run was completed without the rest.
- After a passing error of the function of an item only the functions are called again that have failed. What the others
  have returned is kept.
- The report of a run that was completed before has its steps.
- For those who connect a database of their own: `Store` has new calls, `open`, `split`, `beat` and `cause` have more to
  say, and there is one more `Ending`.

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
- MongoDB: a run that was deleted while somebody began it anew could have two open rounds. An index refuses the second
  one now. PostgreSQL: a start whose run is deleted just then makes it, instead of failing.
- MongoDB: a step that was begun right before a failover could be missed when the run was completed, or the part around
  it. The new primary does not know at once how much of what it has is sure.
- PostgreSQL: a start that has lost the answer to its first call, and asks again when others have completed the run and
  begun it anew, works in the new round. It failed, because that one did not know it.
- PostgreSQL: old runs can be deleted in a database with a publication for all tables.
- PostgreSQL: the error says so if the server refuses connections.
- `csv` into a type with a list of values that take no field, such as `Vec<()>`, is an error of the row. It never came
  to an end.
- `csv` refuses a delimiter that ends a line or is the quote. It took the file apart in wrong places.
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

[Unreleased]: https://github.com/jjjjjunhyung/batchwright/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/jjjjjunhyung/batchwright/compare/v0.0.1...v0.1.0
[0.0.1]: https://github.com/jjjjjunhyung/batchwright/releases/tag/v0.0.1
