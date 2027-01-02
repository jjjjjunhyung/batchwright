### Added

- `operate(&store, args)` gives your program commands for whoever operates its jobs, with one line, for every database
  and without a feature: `runs`, `show`, `rejects`, `check`, `stop`, `unblock`, `abandon`, `again`, `drop-step`,
  `delete` and `prepare`. What cannot be undone only says what it would do, unless there is a `--yes`. With `--json` the
  commands that look print one JSON object in each line, for other programs.
- `check` is for an alarm, and ends with 2 if something is not well. `--late import-orders=26h` notices a job that was
  not completed in time, also if nobody has started it, `--idle 1h` a run that nobody goes on with, and `--unclean` one
  that was completed although something was left out.
- The program `batchwright` has the same commands for somebody without a program of their own: `cargo install
  batchwright --features cli`. The address of the database comes from `DATABASE_URL`.
- The report of a start has the numbers of the whole run, over all its starts and processes. `report.is_clean()` says
  whether nothing was left out, `report.step("load")` finds a step, `StepReport::times` says where its time went, and
  `println!("{report}")` prints a few lines for the end of a program.
- `Job::max_starts(5)` refuses to begin once so many starts in a row have failed or vanished without saving anything. So
  a scheduler does not repeat for weeks what cannot work. Once the reason is gone, `unblock` lets the job begin again.

### Changed

- The error of a call that looks at runs or changes them, and that of `connect`, says what the database has said,
  without the names of the driver's own types around it.
