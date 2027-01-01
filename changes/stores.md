### Added

- `store.find("import-orders", "2026-12-27")` returns one run by its key. If it was begun again, this is the last round.
- `store.starts(run, limit)` returns the starts of a run, and what each of them has done for each step: when it came to the step and how
  long it took, how many parts it has worked on, what it has read and written, why it has failed, and where its time went. This is kept
  from this version on, in the new table `batchwright_work`.
- A run says more about itself: how many starts it has had and how many are at work on it, how many items were read, written and set
  aside or are in doubt, how many steps have no result, and with `is_clean()` whether nothing at all was left out. Once a run is
  completed this is stored in it, so nobody waits for it, however many parts there are.
- `RunQuery` asks for the runs with a `key`, for those on which nobody has worked for some time (`idle`), for those that were completed but
  not with everything (`unclean`), and for those that ended long ago (`ended_before`).
- `Pg::schema("batch")` keeps the tables in a schema of their own, wherever the `search_path` leads. `prepare` makes it.
- A start that was refused, for example because of other parameters, ends with `refused` and not with `failed`, so it is no reason for
  an alarm.
- PostgreSQL 19 and MongoDB 9.0 are supported, and tested like the others.
- `docs/tables.md` says which rights each call needs, with the statements for a role that does not own the tables. A test tries all of
  them.

### Changed

- Call `prepare` once after you have changed the program, or run the statements in the new constant `postgres::ADDITIONS`. A program that
  misses something in the tables says so before it does anything. Jobs can be at work meanwhile, and programs with 0.1.0 go on with the
  tables after that, so you can replace one program after the other. In PostgreSQL a role that does not own the tables also needs to
  select, insert and update rows of `batchwright_work`.
- `RunInfo::last_start` is a start that is at work, if there is one. Before, a start that came later and was refused at once could hide it.
- If `prepare` has to change a table that somebody keeps locked, it gives way after half a second, and tries again for two minutes. Jobs
  that want the table as well wait behind it for no longer than that half a second at a time.
- A program leaves alone what only a newer version can have written into a run, with an error of the kind `Tables`.

### Fixed

- PostgreSQL: to take a part is as fast for a role that does not own the tables. A step with 20,000 parts took ten times as long for
  it, and one with 300,000 hardly got on. The engine does not run `analyze` any more, so the two warnings in the log of the server
  after each large split are gone as well.
- MongoDB 9.0 has new numbers for what is wrong with a document, for example with a place under a `2dsphere` index. Such an item is a bad
  one again, and does not end the step. The same goes for a text that `$substrBytes` cuts in the middle of a letter, in every version.
