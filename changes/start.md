### Added

- `Job::stop_on_signals` stops the job at SIGTERM and Ctrl-C, and the next signal ends the program at once.
  `Job::stop_within` says how long that may take, for Kubernetes or `docker stop`, which kill the program after some
  time. What still works when this time is nearly over is cut off and given back, so the next start goes on at once. The
  first one needs the feature `signal`, which is on by default.
- `Error::exit_code()`: 75 if the next start can just go on later, 78 if somebody has to look at it first, and 1 for the
  others.
- `Job::watch` calls a function with what the start has done since the last time: after each save, at the end of each
  step and at the end of the start. It is for metrics, or for a program that shows how far it has come.
- `Cx::each_start` does something in every start and every process, such as getting a token that is good for an hour.
  Nothing of it is kept.
- `Job::mask_data` changes the key of a run and the positions of items before others see them, in the log, in errors and
  in the table of the items that were set aside. So the address of a customer can be the key of a run.
- The log says what an operator wants to know while a job works:
  - `a step begins`, and every 30 seconds `at work`, with how much was read, written and set aside, and how many records
    each second.
  - `a part has failed`, at that moment and not only at the end of the step.
  - `nothing was saved for a while`, after 10 minutes unless set, so that a function that hangs shows long before its
    step fails.
  - That the database does not answer, within 10 seconds, and that it answers again. 0.1.0 said nothing until it gave
    up, after some minutes.

### Changed

- The lines of the log are meant for alarms now. Rule R32 has all of them with their levels and fields, and says which
  stay the same in all versions 1.x. A step that an earlier start has done is not said to be done once more, and `tries
  again` is only a warning once the same thing has failed for a second.
- PostgreSQL ends a statement in a transaction of the job within two seconds if the process was killed or the function
  was cut off, and not only after a lease. So its locks are gone sooner. Version 13 cannot do this.
- An error or a `mask` whose own code panics does not end anything any more. The text says that it cannot be shown.

### Fixed

- A log as JSON lost the name of the job, because the span and its field had the same name.
