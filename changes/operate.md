### Added

- `operate(&store, args)` gives your program commands for whoever operates its jobs, with one line, for every database and without a feature:
  `runs`, `show`, `rejects`, `check`, `stop`, `unblock`, `abandon`, `again`, `drop-step`, `delete` and `prepare`. `show import-orders` says
  which step has failed and why, what was set aside, what each start has done and where its time went, and what to do now. What cannot be
  undone only says what it would do, unless there is a `--yes`.
- `check` is for an alarm. It ends with 0 if all is well, and with 2 if something is not. `--late import-orders=26h` notices a job that was not
  completed in time, also if nobody has started it, `--idle 1h` a run that nobody goes on with, and `--unclean` one that was completed
  although items were set aside or are in doubt.
- With `--json` the commands print one JSON object in each line for other programs. Its fields stay the same in all versions 1.x.
- The program `batchwright` has the same commands for somebody without a program of their own: `cargo install batchwright --features cli`. It
  takes the address of the database from `DATABASE_URL`, connects over TLS, and shows the password nowhere.
- `Job::max_starts(5)` refuses to begin once so many starts in a row have failed or vanished without saving anything, and says why the last
  one has failed. So a scheduler does not repeat for weeks what cannot work. Once the reason is gone, `unblock` lets the job begin again.
- The report of a start has the numbers of the whole run, over all its starts and processes: what was read and written, what was set aside
  or is in doubt, and how many steps have no result. `report.is_clean()` says whether nothing was left out, `report.step("load")` finds a
  step, and `println!("{report}")` prints a few lines for the end of a program.
- `RunQuery::completed_within` asks for the runs that were completed in the last hours or days, and `RunInfo::unblocked_at` says when somebody has
  called `unblock` last.
- `Store::prepare` makes the tables of any store, for programs that do not know which one they have.

### Changed

- The address of a database that cannot be read is an error of the kind `Misuse`, and not `Database`. Nobody gets further by trying again, so
  `exit_code` makes 78 of it.
- An error of `connect`, or of a call that looks at runs or changes them, says what the database has said, without the names of the driver's
  own types around it.
