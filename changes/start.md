### Changed

- A panic of a function of the job is an error of that function now. The other parts are finished, the start is noted as failed with
  the text of the panic, and the next start goes on at once. After that the panic goes on, so the program ends as before. In 0.1.0 the
  start looked as if its process had been killed: the next ones waited for the lease, longer each time, and after five of them the part
  was given up.
- An error or a `mask` whose own code panics does not end anything any more. The text says that it cannot be shown.
- The log says more, and it is meant for alarms now. Rule R32 in `docs/rules.md` has all events with their levels and fields, and says which
  of them stay the same in all versions 1.x.
  - The span of a job has the field `job`, which was `name`. In a log as JSON the name of the span took its place.
  - A time is a number of milliseconds: `elapsed_ms`, `after_ms`, `lease_ms`.
  - `the step is done` has the items in doubt as well. A step that an earlier start has done says `the step was done before`, on the level
    `DEBUG`, and so do the steps inside of parts. So nobody counts anything twice.

### Added

- A start whose database goes away says so after 5 seconds, and not only once it gives up. In 0.1.0 nothing was in the log for 166 seconds
  with PostgreSQL, and for 235 with MongoDB. It also says that its leases cannot be renewed, so that others can take it for dead.
- `a part has failed` is in the log at that moment, and not only at the end of the step.
- `at work` every 30 seconds: how much of a step was read, written and set aside, and how many records it reads each second.
- `nothing was saved for a while` after a sixth of the `stall_limit`, which is 10 minutes unless set. So a function that hangs shows long
  before its step fails.
- `StepReport::times` says where the time of a step went: reading, working, writing, saving and waiting.
- `Job::watch` calls a function with what the start has done since the last time: after each save, at the end of each step and at the end
  of the start. It is for metrics, or for a program that shows how far it has come.
- `Cx::each_start` does something in every start and every process, such as getting a token that is good for an hour. It has the tries, the
  time limit and the place in the log of a step, and nothing of it is kept.
- The tables keep what each start has done for each step: how many parts it had, what it has read and written, where the time went, and how
  it ended. This is written down with the heartbeat and at the end of the start. If that fails, for example because the role has no right
  to the new table, a warning says so and the job goes on.
