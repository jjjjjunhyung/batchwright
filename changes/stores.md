### Added

- `store.find("import-orders", "2026-12-27")` returns one run by its key, and `store.starts(run, limit)` what each start
  of it has done for each step: how long it took, how many parts it has worked on, what it has read and written, where
  its time went, and why it has failed. This history is kept from this version on, in the new table `batchwright_work`.
- A run says how many starts it has had, how many are at work on it, what was read and written, what was left out, and
  with `is_clean()` whether nothing was. `RunQuery` asks for runs by all of this: `key`, `idle`, `unclean`,
  `completed_within` and `ended_before`.
- `Pg::schema("batch")` keeps the tables in a schema of their own, wherever the `search_path` leads.
- `Store::prepare` makes the tables of any store, for programs that do not know which one they have.
- PostgreSQL 19 and MongoDB 9.0 are supported, and tested like the others.
- `docs/tables.md` says which rights each call needs, with the statements for a role that does not own the tables, and
  has all queries for MySQL and MariaDB as well.

### Changed

- Programs with different versions can work with the same tables at the same time, from 0.1.0 on. A program that misses
  something in them says so before it does anything. One that finds something that only a newer version can have written
  leaves the run alone.
- `prepare` gives way if somebody else has locked a table that it has to change, and tries again for two minutes. So no
  job waits for it for longer than half a second at a time.
- `RunInfo::last_start` is a start that is at work, if there is one. Before, a start that came later and was refused at
  once could hide it.

### Fixed

- PostgreSQL: the row in `batchwright_lease` that a process could leave behind, if it died right after the last save of a
  part, goes away when the run is completed.
- PostgreSQL: to take a part is as fast for a role that does not own the tables. A step with 20,000 parts took ten times
  as long for it. The engine does not run `analyze` any more, so the two warnings in the log of the server after each
  large split are gone as well.
- MongoDB 9.0 has new numbers for what is wrong with a document, for example with a place under a `2dsphere` index. Such
  an item is a bad one again, and does not end the step. The same goes for a text that `$substrBytes` cuts in the middle
  of a letter, in every version.
